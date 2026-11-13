use bytes::Bytes;
use foundationdb::options::MutationType;

use crate::command::{CasTxn, Compare, KeyValue, Mutation, TxnOutcome};
use crate::error::Error;
use crate::fdb::{MAX_ATTEMPTS, Read, TRANSACTION_TIMEOUT_CODE, Tx};
use crate::layout::{
    CHUNK_SIZE, CRecord, LRecord, OP_DELETE, OP_PUT, VHeader, c_bucket, encode_i64, resource_of,
};
use crate::rev::CommitVersion;
use crate::store::range::read_value;
use crate::store::{Store, new_req_id};

impl Store {
    pub async fn cas_txn(&self, txn: CasTxn) -> Result<TxnOutcome, Error> {
        let req_id = new_req_id();
        let l_key = self.layout.pack_l_key(&txn.key);

        for _ in 0..MAX_ATTEMPTS {
            let tx = self.db.transaction()?;
            let rv = tx.read_version().await?;
            let latest = tx
                .get(&l_key, Read::Tracked)
                .await?
                .as_deref()
                .map(LRecord::decode)
                .transpose()?;

            let live = latest.as_ref().filter(|record| !record.tombstone);

            let matched = match txn.compare {
                Compare::Mod(expected) => {
                    live.map_or(0, |record| self.codec.from_commit(record.mod_commit)) == expected
                }
                Compare::Version(expected) => live.map_or(0, |record| record.version) == expected,
            };

            let mut outcome = TxnOutcome {
                succeeded: matched,
                revision: self.codec.rv_upper(rv),
                deleted: 0,
                kv: None,
            };

            if !matched {
                if txn.get_on_failure
                    && let Some(record) = live
                {
                    let mod_rev = self.codec.from_commit(record.mod_commit);
                    let visible = record
                        .view(mod_rev)
                        .ok_or_else(|| Error::data_loss("live record without view", &txn.key))?;
                    let value = read_value(
                        &tx,
                        &self.layout,
                        &txn.key,
                        visible.commit,
                        visible.raw_len as usize,
                        (visible.raw_len as usize).div_ceil(CHUNK_SIZE),
                    )
                    .await?;

                    outcome.kv = Some(KeyValue {
                        key: txn.key.clone(),
                        value,
                        mod_revision: visible.mod_rev,
                        create_revision: visible.create_rev,
                        version: visible.version,
                        lease: 0,
                    });
                }
                return Ok(outcome);
            }

            match &txn.then {
                Mutation::Delete => {
                    let Some(record) = live else {
                        return Ok(outcome);
                    };
                    self.write_delete(&tx, &txn.key, &req_id, record)?;
                    outcome.deleted = 1;
                }
                Mutation::Put { value } => {
                    self.write_put(&tx, &txn.key, value, &req_id, latest.as_ref())?;
                }
            }

            let versionstamp = tx.get_versionstamp();
            match tx.commit().await {
                Ok(_) => {
                    let stamp = versionstamp.await.unwrap();
                    let vs10: [u8; 10] = stamp.as_ref().try_into().unwrap();
                    outcome.revision = self.codec.from_commit(CommitVersion::from_vs10(&vs10));
                    return Ok(outcome);
                }
                Err(error)
                    if error.is_maybe_committed() || error.code() == TRANSACTION_TIMEOUT_CODE =>
                {
                    return Err(Error::CommitUnknown);
                }
                Err(error) if error.is_retryable() => continue,
                Err(error) => return Err(error.into()),
            }
        }

        Err(Error::Timeout)
    }

    fn write_put(
        &self,
        tx: &Tx,
        key: &Bytes,
        value: &Bytes,
        req_id: &[u8; 16],
        old: Option<&LRecord>,
    ) -> Result<(), Error> {
        let create = old.is_none_or(|o| o.tombstone);
        let version = match old {
            Some(o) if !o.tombstone => o.version + 1,
            _ => 1,
        };

        let create_rev = match old {
            Some(o) if !o.tombstone => {
                if o.create_self {
                    self.codec.from_commit(o.mod_commit)
                } else {
                    o.create_rev
                }
            }
            _ => 0,
        };

        let header = VHeader {
            chunks: value.len().div_ceil(CHUNK_SIZE) as u16,
            raw_len: value.len() as u32,
            create_self: create,
            create_rev,
            version,
            lease: 0,
            req_id: *req_id,
        };

        self.write_chunks(tx, key, value, &header);

        let record = LRecord {
            tombstone: false,
            create_self: create,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev,
            version,
            lease: 0,
            req_id: *req_id,
            raw_len: value.len() as u32,
        };

        let change = CRecord {
            op: OP_PUT,
            prev_tombstone: old.is_some_and(|o| o.tombstone),
            prev_commit: old.map(|o| o.mod_commit).unwrap_or(CommitVersion::ZERO),
            key: key.clone(),
        };

        self.write_records(tx, key, &record, &change)?;
        if create {
            self.counter_add(tx, key, 1)?;
        }
        Ok(())
    }

    fn write_delete(
        &self,
        tx: &Tx,
        key: &Bytes,
        req_id: &[u8; 16],
        old: &LRecord,
    ) -> Result<(), Error> {
        let mut header = VHeader::tombstone();
        header.req_id = *req_id;
        self.write_chunks(tx, key, &[], &header);
        let record = LRecord {
            tombstone: true,
            create_self: false,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev: 0,
            version: 0,
            lease: 0,
            req_id: *req_id,
            raw_len: 0,
        };
        let change = CRecord {
            op: OP_DELETE,
            prev_tombstone: false,
            prev_commit: old.mod_commit,
            key: key.clone(),
        };
        self.write_records(tx, key, &record, &change)?;
        self.counter_add(tx, key, -1)
    }

    fn write_records(
        &self,
        tx: &Tx,
        key: &[u8],
        record: &LRecord,
        change: &CRecord,
    ) -> Result<(), Error> {
        let l_key = self.layout.pack_l_key(key);
        tx.atomic_op(
            &l_key,
            &record.encode_versionstamped(),
            MutationType::SetVersionstampedValue,
        );
        let c_key = self.layout.pack_c_versionstamped_key(c_bucket(key));
        tx.atomic_op(&c_key, &change.encode(), MutationType::SetVersionstampedKey);
        Ok(())
    }

    fn write_chunks(&self, tx: &Tx, key: &[u8], value: &[u8], header: &VHeader) {
        let param = self.layout.pack_v_versionstamped_key(key, 0);
        tx.atomic_op(&param, &header.encode(), MutationType::SetVersionstampedKey);
        for chunk in 0..value.len().div_ceil(CHUNK_SIZE) {
            let start = chunk * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(value.len());
            let param = self.layout.pack_v_versionstamped_key(key, chunk as i64 + 1);
            tx.atomic_op(
                &param,
                &value[start..end],
                MutationType::SetVersionstampedKey,
            );
        }
    }

    fn counter_add(&self, tx: &Tx, key: &[u8], delta: i64) -> Result<(), Error> {
        if let Some(resource) = resource_of(key) {
            let key = self.layout.pack_counter_key(resource);
            tx.atomic_op(&key, &encode_i64(delta), MutationType::Add);
        }
        Ok(())
    }
}
