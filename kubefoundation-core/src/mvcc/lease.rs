use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use super::cache::CacheWritePolicy;
use super::write::MvccTxn;
use crate::Error;
use crate::command::REVOKE_EVENT_OVERHEAD_BYTES;
use crate::fdb::{
    FDB_BATCH_TX_BYTES, MutationType, RangeOption, StampedWrite, StreamingMode, Tx, TxBudget,
    WritePolicy, WriteStep,
};
use crate::layout::{
    LATEST_RECORD_LEN, LEASE_REVOKING_EXPIRY_MS, LatestRecord, LeaseRecord, VALUE_HEADER_LEN,
    encoded_key_len,
};
use crate::metrics::{TxOp, record_revision_current};
use crate::rev::CommitVersion;

const REVOKE_LATEST_WINDOW: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RevokeStep {
    Continue,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExpiredLease {
    id: i64,
    expiry_ms: i64,
}

#[cfg(all(test, feature = "fdb-tests"))]
impl ExpiredLease {
    pub(crate) fn for_test(id: i64, expiry_ms: i64) -> Self {
        Self { id, expiry_ms }
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(crate) async fn prepare_revoke_for_test(
        &self,
        txn: &mut MvccTxn<'_>,
        id: i64,
        expiry_ms: i64,
        batch: usize,
        page_bytes: usize,
    ) -> Result<WriteStep<RevokeStep>, Error> {
        let commit = self.cluster.codec.to_commit(id);
        self.prepare_revoke_lease_step(txn, id, commit, expiry_ms, batch, page_bytes)
            .await
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExpiredLeases {
    Expired(Vec<ExpiredLease>),
    NextExpiry(Option<i64>),
}

struct ExpiredScanBounds<'a> {
    mvcc: &'a Mvcc,
    expired: (&'a [u8], &'a [u8]),
    unexpired: (&'a [u8], &'a [u8]),
    limit: usize,
}

enum RevokeAction {
    Delete(Bytes, LatestRecord),
    Detach(Bytes),
}

struct RevokeArgs {
    id: i64,
    commit: CommitVersion,
    expiry_ms: i64,
    batch: usize,
    page_bytes: usize,
}

fn estimate_delete_tx_bytes(key: &[u8], latest_key_len: usize) -> usize {
    let value_key_len = latest_key_len.saturating_add(24);
    let attach_key_len = latest_key_len.saturating_add(24);
    let latest_op = Tx::cost_atomic_op(latest_key_len, LATEST_RECORD_LEN + 4);
    let tombstone_op = Tx::cost_atomic_op(value_key_len, VALUE_HEADER_LEN);
    let change_op = Tx::cost_atomic_op(48, key.len().saturating_add(48));
    let detach_op = Tx::cost_clear(attach_key_len);
    let counters = if key.starts_with(b"/registry/") {
        Tx::cost_atomic_op(latest_key_len, 8).saturating_mul(5)
    } else {
        0
    };
    let barrier = Tx::cost_read_conflict(48);
    latest_op
        .saturating_add(tombstone_op)
        .saturating_add(change_op)
        .saturating_add(detach_op)
        .saturating_add(counters)
        .saturating_add(barrier)
}

fn estimate_detach_tx_bytes(key: &[u8]) -> usize {
    Tx::cost_clear(encoded_key_len(key).saturating_add(48))
}

impl Mvcc {
    pub(crate) async fn put_lease(&self, ttl_secs: i64, expire_at_ms: i64) -> Result<i64, Error> {
        if expire_at_ms <= LEASE_REVOKING_EXPIRY_MS {
            return Err(Error::Invalid("lease expiry must be positive"));
        }
        let res = self
            .cluster
            .db
            .write_stamped(
                TxOp::LeaseGrant,
                WritePolicy::AtMostOnce,
                TxBudget::Op,
                &(self, ttl_secs, expire_at_ms),
                |tx, &(mvcc, ttl_secs, expire_at_ms)| {
                    Box::pin(async move {
                        mvcc.fence_leader(tx).await?;
                        let record = LeaseRecord {
                            ttl_secs,
                            expire_at_ms,
                            revoking: false,
                        };
                        tx.atomic_op(
                            &mvcc.cluster.layout.pack_lease_record_versionstamped_key(),
                            &record.encode(),
                            MutationType::SetVersionstampedKey,
                        );
                        tx.atomic_op(
                            &mvcc
                                .cluster
                                .layout
                                .pack_lease_expiry_versionstamped_key(expire_at_ms),
                            &[],
                            MutationType::SetVersionstampedKey,
                        );
                        Ok(WriteStep::Commit(()))
                    })
                },
            )
            .await?;
        match res {
            StampedWrite::Skipped(()) => Err(Error::Internal("lease grant did not commit".into())),
            StampedWrite::Committed { commit, .. } => {
                let rev = self.cluster.codec.to_revision(commit);
                record_revision_current(rev);
                Ok(rev)
            }
        }
    }

    pub(crate) async fn find_expired_leases(
        &self,
        now_ms: i64,
        limit: usize,
    ) -> Result<ExpiredLeases, Error> {
        if self.fence.is_lost() {
            return Err(Error::LeadershipLost);
        }
        let (expired_begin, expired_end) = self.cluster.layout.lease_expired_range(now_ms);
        let (unexpired_begin, unexpired_end) = self.cluster.layout.lease_unexpired_range(now_ms);
        let bounds = ExpiredScanBounds {
            mvcc: self,
            expired: (expired_begin.as_slice(), expired_end.as_slice()),
            unexpired: (unexpired_begin.as_slice(), unexpired_end.as_slice()),
            limit,
        };
        self.cluster
            .db
            .read(TxOp::LeaseFindExpired, TxBudget::Op, &bounds, |tx, args| {
                Box::pin(async move {
                    let ((), rows) = futures::try_join!(args.mvcc.fence_read(tx), async {
                        tx.get_range(
                            &RangeOption {
                                limit: Some(args.limit),
                                mode: StreamingMode::WantAll,
                                ..RangeOption::from(args.expired)
                            },
                            1,
                            true,
                        )
                        .await
                        .map_err(Error::from)
                    })?;
                    if !rows.is_empty() {
                        let mut expired = Vec::with_capacity(rows.len());
                        for row in rows.iter() {
                            let (expiry_ms, commit) = args
                                .mvcc
                                .cluster
                                .layout
                                .unpack_lease_expiry_key(row.key())?;
                            let id = args.mvcc.cluster.codec.to_revision(commit);
                            expired.push(ExpiredLease { id, expiry_ms });
                        }
                        return Ok(ExpiredLeases::Expired(expired));
                    }
                    let next_rows = tx
                        .get_range(
                            &RangeOption {
                                limit: Some(1),
                                mode: StreamingMode::Exact,
                                ..RangeOption::from(args.unexpired)
                            },
                            1,
                            true,
                        )
                        .await?;
                    let next_expiry_ms = if let Some(row) = next_rows.iter().next() {
                        let (expiry_ms, _) = args
                            .mvcc
                            .cluster
                            .layout
                            .unpack_lease_expiry_key(row.key())?;
                        Some(expiry_ms)
                    } else {
                        None
                    };
                    Ok(ExpiredLeases::NextExpiry(next_expiry_ms))
                })
            })
            .await
    }

    pub(crate) async fn revoke_lease_step(
        &self,
        lease: &mut ExpiredLease,
        batch: usize,
        page_bytes: usize,
    ) -> Result<RevokeStep, Error> {
        let args = RevokeArgs {
            id: lease.id,
            commit: self.cluster.codec.to_commit(lease.id),
            expiry_ms: lease.expiry_ms,
            batch,
            page_bytes,
        };
        let (step, _) = self
            .write_events(
                TxOp::LeaseRevoke,
                TxBudget::batch_op(),
                &args,
                |mvcc, args, txn| {
                    Box::pin(mvcc.prepare_revoke_lease_step(
                        txn,
                        args.id,
                        args.commit,
                        args.expiry_ms,
                        args.batch,
                        args.page_bytes,
                    ))
                },
            )
            .await?;
        if step == RevokeStep::Continue {
            lease.expiry_ms = LEASE_REVOKING_EXPIRY_MS;
        }
        Ok(step)
    }

    async fn prepare_revoke_lease_step(
        &self,
        txn: &mut MvccTxn<'_>,
        id: i64,
        commit: CommitVersion,
        expiry_ms: i64,
        batch: usize,
        page_bytes: usize,
    ) -> Result<WriteStep<RevokeStep>, Error> {
        let record_key = self.cluster.layout.pack_lease_record_key(commit);
        let expiry_key = self.cluster.layout.pack_lease_expiry_key(expiry_ms, commit);
        let revoking_expiry_key = self
            .cluster
            .layout
            .pack_lease_expiry_key(LEASE_REVOKING_EXPIRY_MS, commit);

        let (rv, mut record, was_revoking, more, keys) = {
            let tx = txn.tx();
            let (rv, (), raw_record) = futures::try_join!(
                async { tx.get_read_version().await.map_err(Error::from) },
                self.fence_leader(tx),
                async { tx.get(&record_key, false).await.map_err(Error::from) },
            )?;

            let Some(raw_record) = raw_record else {
                let dangling = if expiry_ms == LEASE_REVOKING_EXPIRY_MS {
                    tx.get(&expiry_key, false).await?.is_some()
                } else {
                    let (a, b) = futures::try_join!(
                        async { tx.get(&expiry_key, false).await.map_err(Error::from) },
                        async {
                            tx.get(&revoking_expiry_key, false)
                                .await
                                .map_err(Error::from)
                        },
                    )?;
                    a.is_some() || b.is_some()
                };
                if dangling {
                    return Err(Error::data_loss("dangling lease expiry index", &expiry_key));
                }
                return Ok(WriteStep::Done(RevokeStep::Done));
            };

            let record = LeaseRecord::decode(&raw_record, &record_key)?;
            let was_revoking = record.revoking;
            if !was_revoking && expiry_ms != record.expire_at_ms {
                return Err(Error::data_loss("lease expiry index mismatch", &expiry_key));
            }

            let bounds = self.cluster.layout.lease_attachment_range(commit);
            let rows = tx
                .get_range(
                    &RangeOption {
                        limit: Some(batch),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((bounds.0.as_slice(), bounds.1.as_slice()))
                    },
                    1,
                    false,
                )
                .await?;
            let more = rows.more();
            let mut keys = Vec::with_capacity(rows.len());
            for row in rows.iter() {
                keys.push(
                    self.cluster
                        .layout
                        .unpack_lease_attachment_key(commit, row.key())?,
                );
            }
            drop(rows);
            (rv, record, was_revoking, more, keys)
        };

        txn.set_read_version(rv);

        let mut deleted = 0usize;
        let mut processed = 0usize;
        let mut est_event_bytes = 0usize;
        let mut truncated = false;
        for window in keys.chunks(REVOKE_LATEST_WINDOW) {
            let window_read_bytes: usize = window
                .iter()
                .map(|key| Tx::cost_read_conflict(encoded_key_len(key).saturating_add(32)))
                .sum();
            if (deleted > 0 && est_event_bytes >= page_bytes)
                || (processed > 0
                    && txn.tx().estimated_bytes().saturating_add(window_read_bytes)
                        >= FDB_BATCH_TX_BYTES)
            {
                truncated = true;
                break;
            }
            let (window_actions, prev_kvs, window_truncated) = {
                let tx = txn.tx();
                let records = stream::iter(window.iter().cloned())
                    .map(|key| async move {
                        let latest_key = self.cluster.layout.pack_latest_key(&key);
                        let latest_key_len = latest_key.len();
                        let raw = tx.get(&latest_key, false).await?;
                        let latest = raw
                            .as_deref()
                            .map(|raw| LatestRecord::decode(raw, &key))
                            .transpose()?;
                        Ok::<_, Error>((key, latest_key_len, latest))
                    })
                    .buffered(super::BG_SCAN_CONCURRENCY)
                    .try_collect::<Vec<_>>()
                    .await?;

                let tx_base_bytes = tx.estimated_bytes();
                let mut window_tx_bytes = 0usize;
                let mut window_truncated = false;
                let mut actions = Vec::with_capacity(records.len());
                for (key, latest_key_len, current) in records {
                    if let Some(latest) = current
                        && !latest.is_tombstone()
                        && latest.header.lease == id
                    {
                        let est_event = key
                            .len()
                            .saturating_mul(2)
                            .saturating_add(latest.header.raw_len as usize)
                            .saturating_add(REVOKE_EVENT_OVERHEAD_BYTES);
                        let est_tx = estimate_delete_tx_bytes(&key, latest_key_len);
                        if (deleted > 0 && est_event_bytes.saturating_add(est_event) > page_bytes)
                            || (processed > 0
                                && tx_base_bytes
                                    .saturating_add(window_tx_bytes)
                                    .saturating_add(est_tx)
                                    > FDB_BATCH_TX_BYTES)
                        {
                            window_truncated = true;
                            break;
                        }
                        est_event_bytes = est_event_bytes.saturating_add(est_event);
                        window_tx_bytes = window_tx_bytes.saturating_add(est_tx);
                        deleted += 1;
                        processed += 1;
                        actions.push(RevokeAction::Delete(key, latest));
                    } else {
                        let est_tx = estimate_detach_tx_bytes(&key);
                        if processed > 0
                            && tx_base_bytes
                                .saturating_add(window_tx_bytes)
                                .saturating_add(est_tx)
                                > FDB_BATCH_TX_BYTES
                        {
                            window_truncated = true;
                            break;
                        }
                        window_tx_bytes = window_tx_bytes.saturating_add(est_tx);
                        processed += 1;
                        actions.push(RevokeAction::Detach(key));
                    }
                }

                let refs: Vec<(&Bytes, &LatestRecord)> = actions
                    .iter()
                    .filter_map(|action| match action {
                        RevokeAction::Delete(key, latest) => Some((key, latest)),
                        RevokeAction::Detach(_) => None,
                    })
                    .collect();
                let prev_kvs = self.prefetch_revoke_prev_kvs(tx, &refs).await?;
                (actions, prev_kvs, window_truncated)
            };

            let mut prev_kvs = prev_kvs.into_iter();
            for action in window_actions {
                match action {
                    RevokeAction::Delete(key, latest) => {
                        let prev_kv = prev_kvs.next().expect("prefetched prev_kv count matches");
                        txn.delete(&key, &latest, prev_kv)?;
                    }
                    RevokeAction::Detach(key) => {
                        txn.detach(id, &key);
                    }
                }
            }
            if window_truncated {
                truncated = true;
                break;
            }
        }
        if !more && !truncated {
            txn.tx().clear(&record_key);
            if was_revoking {
                txn.tx().clear(&revoking_expiry_key);
            } else {
                txn.tx().clear(&expiry_key);
            }
            Ok(WriteStep::Commit(RevokeStep::Done))
        } else {
            if !was_revoking {
                record.revoking = true;
                txn.tx().set(&record_key, &record.encode());
                txn.tx().clear(&expiry_key);
                txn.tx().set(&revoking_expiry_key, &[]);
            }
            Ok(WriteStep::Commit(RevokeStep::Continue))
        }
    }

    async fn prefetch_revoke_prev_kvs(
        &self,
        tx: &crate::fdb::Tx,
        refs: &[(&Bytes, &LatestRecord)],
    ) -> Result<Vec<crate::command::KeyValue>, Error> {
        stream::iter(0..refs.len())
            .map(|i| self.live_kv(tx, refs[i].0, refs[i].1, None, CacheWritePolicy::NoWrite))
            .buffered(super::BG_SCAN_CONCURRENCY)
            .try_collect()
            .await
    }
}
