use bytes::Bytes;

use super::{
    CommitState, PendingCommit, ReceiptOutcome, Store, read_value, retry_commit, retry_write,
};
use crate::command::{KeyValue, TxnOutcome};
use crate::fdb::{MutationType, Tx};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LatestRecord, OP_DELETE, OP_PUT, REQUEST_KIND_CAS, ValueHeader,
    change_bucket, counter_prefix_parent, encode_i64,
};
use crate::metrics::{
    RecoveryKind, RetryReason, TxOp, record_commit_unknown, record_revision_current,
};
use crate::rev::CommitVersion;
use crate::{CasTxn, Compare, Error, Mutation};

impl Store {
    pub(crate) async fn cas_txn(&self, txn: CasTxn) -> Result<TxnOutcome, Error> {
        let guard = self.cas_seq.acquire();
        let max_attempts = self.db.max_attempts();
        let mut tx = self.db.tx(TxOp::TxnCas)?;

        for attempt in 1..=max_attempts {
            let (result, wrote) = match self.prepare_cas(&tx, &txn, guard.seq()).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    tx = retry_write(tx, error, attempt, max_attempts, RetryReason::Retryable)
                        .await?;
                    continue;
                }
            };
            if !wrote {
                tx.ok();
                return Ok(result);
            }

            let mut pending = PendingCommit {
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
                            self.codec.to_revision(CommitVersion::from_vs10(vs10));
                        record_revision_current(pending.result.revision);
                        self.changes.notify_one();
                        return Ok(pending.result);
                    }
                    record_commit_unknown(RecoveryKind::Cas);
                    tx = committed.reset();
                }
                Err(error) if error.is_retryable_not_committed() => {
                    tx = retry_commit(error, attempt, max_attempts).await?;
                    continue;
                }
                Err(error) if error.is_maybe_committed() => {
                    record_commit_unknown(RecoveryKind::Cas);
                    tx = error.on_error().await?;
                }
                Err(error) => return Err(error.into_error()),
            }

            match self
                .resolve_receipt(
                    tx,
                    REQUEST_KIND_CAS,
                    RecoveryKind::Cas,
                    guard.seq(),
                    pending.state,
                    "committed request missing from req receipts",
                )
                .await?
            {
                ReceiptOutcome::Committed(commit) => {
                    pending.result.revision = self.codec.to_revision(commit);
                    record_revision_current(pending.result.revision);
                    self.changes.notify_one();
                    return Ok(pending.result);
                }
                ReceiptOutcome::Aborted(committed) => {
                    if attempt == max_attempts {
                        committed.timeout();
                        return Err(Error::Timeout);
                    }
                    tx = self.db.reopen_committed(committed)?;
                }
            }
        }
        unreachable!()
    }

    pub(super) async fn prepare_cas(
        &self,
        tx: &Tx,
        txn: &CasTxn,
        seq: u64,
    ) -> Result<(TxnOutcome, bool), Error> {
        let (rv, (), latest_raw) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
            async {
                tx.get(&self.layout.pack_latest_key(&txn.key), false)
                    .await
                    .map_err(Error::from)
            },
        )?;
        let latest = latest_raw
            .as_deref()
            .map(LatestRecord::decode)
            .transpose()?;
        let live = latest.as_ref().filter(|record| !record.tombstone);
        let matched = match txn.compare {
            Compare::Mod(expected) => {
                live.map_or(0, |record| self.codec.to_revision(record.mod_commit)) == expected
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
                let mod_rev = self.codec.to_revision(record.mod_commit);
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
            return Ok((outcome, false));
        }

        match &txn.then {
            Mutation::Delete => {
                let Some(record) = live else {
                    return Ok((outcome, false));
                };
                self.prepare_receipt(tx, REQUEST_KIND_CAS, seq)?;
                self.write_delete(tx, &txn.key, record)?;
                outcome.deleted = 1;
            }
            Mutation::Put { value, lease } => {
                self.check_lease(tx, *lease).await?;
                self.prepare_receipt(tx, REQUEST_KIND_CAS, seq)?;
                self.write_put(tx, &txn.key, value, *lease, latest.as_ref())?;
            }
        }
        Ok((outcome, true))
    }

    fn write_put(
        &self,
        tx: &Tx,
        key: &Bytes,
        value: &Bytes,
        lease: i64,
        old: Option<&LatestRecord>,
    ) -> Result<(), Error> {
        let create = old.is_none_or(|o| o.tombstone);
        let version = match old {
            Some(o) if !o.tombstone => o.version + 1,
            _ => 1,
        };

        let create_rev = match old {
            Some(o) if !o.tombstone => {
                if o.create_self {
                    self.codec.to_revision(o.mod_commit)
                } else {
                    o.create_rev
                }
            }
            _ => 0,
        };

        let header = ValueHeader {
            chunks: value.len().div_ceil(CHUNK_SIZE) as u16,
            raw_len: value.len() as u32,
            create_self: create,
            create_rev,
            version,
            lease,
        };

        self.write_chunks(tx, key, value, &header);

        let record = LatestRecord {
            tombstone: false,
            create_self: create,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev,
            version,
            lease,
            raw_len: value.len() as u32,
        };

        let change = ChangeRecord {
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
                        .pack_lease_attachment_key(self.codec.versionstamp(old_lease), key),
                );
            }
            if lease != 0 {
                tx.set(
                    &self
                        .layout
                        .pack_lease_attachment_key(self.codec.versionstamp(lease), key),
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
        tx: &Tx,
        key: &Bytes,
        old: &LatestRecord,
    ) -> Result<(), Error> {
        let header = ValueHeader::tombstone();
        self.write_chunks(tx, key, &[], &header);
        let record = LatestRecord {
            tombstone: true,
            create_self: false,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev: 0,
            version: 0,
            lease: 0,
            raw_len: 0,
        };
        let change = ChangeRecord {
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
                    .pack_lease_attachment_key(self.codec.versionstamp(old.lease), key),
            );
        }
        self.counter_add(tx, key, -1)
    }

    fn write_records(
        &self,
        tx: &Tx,
        key: &[u8],
        record: &LatestRecord,
        change: &ChangeRecord,
    ) -> Result<(), Error> {
        let l_key = self.layout.pack_latest_key(key);
        tx.atomic_op(
            &l_key,
            &record.encode_versionstamped(),
            MutationType::SetVersionstampedValue,
        );
        let c_key = self
            .layout
            .pack_change_versionstamped_key(change_bucket(key));
        tx.atomic_op(&c_key, &change.encode(), MutationType::SetVersionstampedKey);
        Ok(())
    }

    fn write_chunks(&self, tx: &Tx, key: &[u8], value: &[u8], header: &ValueHeader) {
        let param = self.layout.pack_value_versionstamped_key(key, 0);
        tx.atomic_op(&param, &header.encode(), MutationType::SetVersionstampedKey);
        for chunk in 0..value.len().div_ceil(CHUNK_SIZE) {
            let start = chunk * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(value.len());
            let param = self
                .layout
                .pack_value_versionstamped_key(key, chunk as i64 + 1);
            tx.atomic_op(
                &param,
                &value[start..end],
                MutationType::SetVersionstampedKey,
            );
        }
    }

    fn counter_add(&self, tx: &Tx, key: &[u8], delta: i64) -> Result<(), Error> {
        let Some(parent) = counter_prefix_parent(key) else {
            return Ok(());
        };
        let value = encode_i64(delta);
        for (idx, _) in parent.match_indices('/') {
            let key = self.layout.pack_counter_key(&parent[..idx]);
            tx.atomic_op(&key, &value, MutationType::Add);
        }
        let key = self.layout.pack_counter_key(parent);
        tx.atomic_op(&key, &value, MutationType::Add);
        Ok(())
    }
}
