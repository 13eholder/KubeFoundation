use bytes::Bytes;
use foundationdb::options::{ConflictRangeType, MutationType, StreamingMode};
use foundationdb::{RangeOption, Transaction};

use crate::command::{CasTxn, Compare, KeyValue, Mutation, TxnOutcome};
use crate::error::Error;
use crate::fdb::MAX_ATTEMPTS;
use crate::layout::{
    CHUNK_SIZE, CRecord, LRecord, OP_DELETE, OP_PUT, VHeader, c_bucket, continue_key, encode_i64,
    resource_of,
};
use crate::rev::CommitVersion;
use crate::store::range::read_value;
use crate::store::{
    CommitState, PendingCommit, Store, new_req_id, retry_commit, retry_recovery, retry_write,
};

impl Store {
    pub async fn cas_txn(&self, txn: CasTxn) -> Result<TxnOutcome, Error> {
        let req_id = new_req_id();
        let mut tx = self.db.transaction()?;

        for attempt in 1..=MAX_ATTEMPTS {
            let (read_version, result, wrote) = match self.prepare_cas(&tx, &txn, &req_id).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    tx = retry_write(tx, error, attempt).await?;
                    continue;
                }
            };
            if !wrote {
                return Ok(result);
            }

            let mut pending = PendingCommit {
                read_version,
                result,
                state: CommitState::Unknown,
            };
            let versionstamp = tx.get_versionstamp();
            match tx.commit().await {
                Ok(committed) => {
                    pending.state = CommitState::Committed;
                    if let Ok(stamp) = versionstamp.await {
                        let vs10 = stamp
                            .as_ref()
                            .try_into()
                            .expect("committed versionstamp must contain 10 bytes");
                        pending.result.revision =
                            self.codec.from_commit(CommitVersion::from_vs10(vs10));
                        return Ok(pending.result);
                    }
                    tx = committed.reset();
                }
                Err(error) if error.is_retryable_not_committed() => {
                    tx = retry_commit(error, attempt).await?;
                    continue;
                }
                Err(error) if error.is_maybe_committed() => {
                    tx = error.on_error().await?;
                }
                Err(error) => return Err((*error).into()),
            }

            if let Some(commit) = self
                .resolve_pending(tx, &txn.key, &req_id, &pending)
                .await?
            {
                pending.result.revision = self.codec.from_commit(commit);
                return Ok(pending.result);
            }
            if attempt == MAX_ATTEMPTS {
                return Err(Error::Timeout);
            }
            tx = self.db.transaction()?;
        }
        unreachable!()
    }

    pub(super) async fn prepare_cas(
        &self,
        tx: &Transaction,
        txn: &CasTxn,
        req_id: &[u8; 16],
    ) -> Result<(i64, TxnOutcome, bool), Error> {
        let rv = tx.get_read_version().await?;
        let latest = tx
            .get(&self.layout.pack_l_key(&txn.key), false)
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
                    tx,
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
                    lease: visible.lease,
                });
            }
            return Ok((rv, outcome, false));
        }

        match &txn.then {
            Mutation::Delete => {
                let Some(record) = live else {
                    return Ok((rv, outcome, false));
                };
                self.write_delete(tx, &txn.key, req_id, record)?;
                outcome.deleted = 1;
            }
            Mutation::Put { value, lease } => {
                self.check_lease(tx, *lease).await?;
                self.write_put(tx, &txn.key, value, *lease, req_id, latest.as_ref())?;
            }
        }
        Ok((rv, outcome, true))
    }

    async fn find_commit(
        &self,
        tx: &Transaction,
        key: &[u8],
        req_id: &[u8; 16],
        read_version: i64,
    ) -> Result<Option<CommitVersion>, Error> {
        if let Some(raw) = tx.get(&self.layout.pack_l_key(key), false).await? {
            let record = LRecord::decode(&raw)?;
            if record.req_id == *req_id {
                return Ok(Some(record.mod_commit));
            }
        }

        let after = self.codec.versionstamp(self.codec.rv_upper(read_version));
        let mut begin = self.layout.v_version_range(key, after).1;
        let end = self.layout.v_range(key).1;
        loop {
            let rows = tx
                .get_range(
                    &RangeOption {
                        limit: Some(1),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((begin.as_slice(), end.as_slice()))
                    },
                    1,
                    true,
                )
                .await?;
            let Some(row) = rows.first() else {
                return Ok(None);
            };
            let (stored_key, commit, chunk) = self.layout.unpack_v_key(row.key())?;
            if stored_key.as_ref() != key || chunk != 0 {
                return Err(Error::data_loss("missing recovery version header", key));
            }
            if VHeader::decode(row.value())?.req_id == *req_id {
                return Ok(Some(commit));
            }
            begin = self.layout.v_version_range(key, commit).1;
        }
    }

    pub(super) async fn resolve_pending(
        &self,
        mut tx: Transaction,
        key: &[u8],
        req_id: &[u8; 16],
        pending: &PendingCommit<TxnOutcome>,
    ) -> Result<Option<CommitVersion>, Error> {
        loop {
            match self
                .find_commit(&tx, key, req_id, pending.read_version)
                .await
            {
                Ok(Some(commit)) => return Ok(Some(commit)),
                Err(error) => {
                    tx = retry_recovery(tx, error).await?;
                    continue;
                }
                Ok(None) => {}
            }
            match pending.state {
                CommitState::Committed => panic!("committed request missing from history"),
                CommitState::Unknown => {}
            }
            let l_key = self.layout.pack_l_key(key);
            tx.add_conflict_range(&l_key, &continue_key(&l_key), ConflictRangeType::Write)?;
            match tx.commit().await {
                Ok(_) => return Ok(None),
                Err(error) => {
                    tx = error.on_error().await?;
                }
            }
        }
    }

    fn write_put(
        &self,
        tx: &Transaction,
        key: &Bytes,
        value: &Bytes,
        lease: i64,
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
            lease,
            req_id: *req_id,
        };

        self.write_chunks(tx, key, value, &header);

        let record = LRecord {
            tombstone: false,
            create_self: create,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev,
            version,
            lease,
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
        let old_lease = old.filter(|o| !o.tombstone).map_or(0, |o| o.lease);
        if old_lease != lease {
            if old_lease != 0 {
                tx.clear(
                    &self
                        .layout
                        .pack_attachment_key(self.codec.versionstamp(old_lease), key),
                );
            }
            if lease != 0 {
                tx.set(
                    &self
                        .layout
                        .pack_attachment_key(self.codec.versionstamp(lease), key),
                    &[],
                );
            }
        }
        if create {
            self.counter_add(tx, key, 1)?;
        }
        Ok(())
    }

    pub(super) fn write_delete(
        &self,
        tx: &Transaction,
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
        if old.lease != 0 {
            tx.clear(
                &self
                    .layout
                    .pack_attachment_key(self.codec.versionstamp(old.lease), key),
            );
        }
        self.counter_add(tx, key, -1)
    }

    fn write_records(
        &self,
        tx: &Transaction,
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

    fn write_chunks(&self, tx: &Transaction, key: &[u8], value: &[u8], header: &VHeader) {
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

    fn counter_add(&self, tx: &Transaction, key: &[u8], delta: i64) -> Result<(), Error> {
        if let Some(resource) = resource_of(key) {
            let key = self.layout.pack_counter_key(resource);
            tx.atomic_op(&key, &encode_i64(delta), MutationType::Add);
        }
        Ok(())
    }
}
