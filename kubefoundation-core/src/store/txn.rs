use bytes::Bytes;
use foundationdb::options::MutationType;

use crate::command::{CasTxn, Compare, KeyValue, Mutation, TxnOutcome};
use crate::error::Error;
use crate::fdb::{MAX_ATTEMPTS, Read, TRANSACTION_TIMEOUT_CODE, Tx};
use crate::layout::{
    CRecord, LRecord, OP_DELETE, OP_PUT, V_HEADER_LEN, VHeader, c_bucket, counter_shard,
    resource_of,
};
use crate::rev::CommitVersion;
use crate::store::range::read_value;
use crate::store::{Store, new_req_id};
use crate::value::{self, CHUNK_SIZE, ValueLayout};

impl Store {
    pub async fn cas_txn(&self, txn: CasTxn) -> Result<TxnOutcome, Error> {
        let req_id = new_req_id();
        let l_key = self.layout.l_key(&txn.key);

        for _ in 0..MAX_ATTEMPTS {
            let tx = self.db.transaction()?;
            let rv = tx.read_version().await?;
            let raw = tx.get(&l_key, Read::Tracked).await?;
            let old = raw.as_deref().map(LRecord::decode).transpose()?;
            let live = old.as_ref().filter(|record| !record.tombstone);
            let matched = match txn.compare {
                Compare::Mod(expected) => {
                    live.map_or(0, |record| self.codec.from_commit(record.mod_commit)) == expected
                }
                Compare::Version(expected) => live.map_or(0, |record| record.version) == expected,
            };
            let mut outcome = TxnOutcome {
                succeeded: matched,
                revision: self.codec.read_upper(rv),
                deleted: 0,
                else_kv: None,
            };

            if !matched {
                if txn.get_on_failure
                    && let Some(record) = live
                {
                    let visible = record
                        .live_view(self.codec)?
                        .ok_or_else(|| Error::data_loss("live record without view", &txn.key))?;
                    let value = read_value(&tx, &self.layout, &txn.key, &visible, None).await?;
                    outcome.else_kv = Some(KeyValue {
                        key: txn.key,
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
                    self.write_put(&tx, &txn.key, value, &req_id, old.as_ref())?;
                }
            }

            let versionstamp = tx.get_versionstamp();
            match tx.commit().await {
                Ok(_) => {
                    let stamp = versionstamp.await.map_err(|_| Error::CommitUnknown)?;
                    let vs10 = stamp
                        .as_ref()
                        .try_into()
                        .map_err(|_| Error::CommitUnknown)?;
                    outcome.revision = self.codec.from_commit(CommitVersion::from_vs10(vs10));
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
        let was_live = old.is_some_and(|o| !o.tombstone);
        let plan = value::plan(value.len())?;
        let version = match old {
            Some(o) if !o.tombstone => o
                .version
                .checked_add(1)
                .ok_or_else(|| Error::data_loss("version overflow", key))?,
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
            chunks: plan.chunks as u16,
            raw_len: value.len() as u32,
            create_self: !was_live,
            create_rev,
            version,
            lease: 0,
            req_id: *req_id,
        };
        self.write_chunks(tx, key, &plan, value, &header)?;
        let record = LRecord {
            tombstone: false,
            create_self: !was_live,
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
        if !was_live {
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
        let plan = value::plan(0)?;
        let mut header = VHeader::tombstone();
        header.req_id = *req_id;
        self.write_chunks(tx, key, &plan, &[], &header)?;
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
        let l_key = self.layout.l_key(key);
        tx.atomic_op(
            &l_key,
            &record.encode_versionstamped_param(),
            MutationType::SetVersionstampedValue,
        );
        let c_key = self.layout.c_versionstamped_param(c_bucket(key));
        tx.atomic_op(&c_key, &change.encode(), MutationType::SetVersionstampedKey);
        Ok(())
    }

    fn write_chunks(
        &self,
        tx: &Tx,
        key: &[u8],
        plan: &ValueLayout,
        value: &[u8],
        header: &VHeader,
    ) -> Result<(), Error> {
        for chunk in 0..plan.chunks {
            let param = self.layout.v_versionstamped_param(key, chunk as i64);
            let start = chunk * CHUNK_SIZE;
            let payload = &value[start..start + plan.payload_len(chunk)];
            if chunk == 0 {
                let mut data = Vec::with_capacity(V_HEADER_LEN + payload.len());
                data.extend_from_slice(&header.encode());
                data.extend_from_slice(payload);
                tx.atomic_op(&param, &data, MutationType::SetVersionstampedKey);
            } else {
                tx.atomic_op(&param, payload, MutationType::SetVersionstampedKey);
            }
        }
        Ok(())
    }

    fn counter_add(&self, tx: &Tx, key: &[u8], delta: i64) -> Result<(), Error> {
        if let Some(resource) = resource_of(key) {
            let key = self.layout.counter_key(resource, counter_shard(key));
            tx.atomic_op(&key, &delta.to_le_bytes(), MutationType::Add);
        }
        Ok(())
    }
}
