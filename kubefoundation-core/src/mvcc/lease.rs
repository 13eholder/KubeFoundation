// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use super::write::{MvccTxn, estimate_record_tx_bytes};
use crate::Error;
use crate::command::estimated_event_bytes;
use crate::fdb::{
    FDB_BATCH_TX_BYTES, MutationType, RangeOption, StampedWrite, StreamingMode, Tx, TxBudget, TxOp,
    WritePolicy, WriteStep,
};
use crate::layout::{
    LEASE_REVOKING_EXPIRY_MS, LatestRecord, LeaseRecord, MAX_KEY_BYTES, STORAGE_KEY_OVERHEAD,
    VALUE_HEADER_LEN, storage_key_len_upper_bound,
};
use crate::metrics::record_revision_current;
use crate::rev::CommitVersion;
use crate::util::continue_key;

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
        self.prepare_revoke_lease_step(txn, ExpiredLease { id, expiry_ms }, batch, page_bytes)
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

struct RevokeBudget {
    batch: usize,
    page_bytes: usize,
    tx_limit: usize,
    processed: usize,
    event_bytes: usize,
}

impl RevokeBudget {
    fn new(batch: usize, page_bytes: usize, begin_len: usize) -> Self {
        let max_end_len = storage_key_len_upper_bound(MAX_KEY_BYTES) + 1;
        let cleanup =
            Tx::cost_clear_range(begin_len, max_end_len) + 3 * Tx::cost_clear(STORAGE_KEY_OVERHEAD);
        Self {
            batch,
            page_bytes,
            tx_limit: FDB_BATCH_TX_BYTES - cleanup,
            processed: 0,
            event_bytes: 0,
        }
    }

    fn next_limit(&self, tx_bytes: usize, cursor_len: usize) -> usize {
        if self.processed == 0 {
            return self.batch.min(REVOKE_LATEST_WINDOW);
        }
        let read =
            Tx::cost_range_conflict(cursor_len, storage_key_len_upper_bound(MAX_KEY_BYTES) + 1);
        if self.event_bytes >= self.page_bytes || tx_bytes + read >= self.tx_limit {
            return 0;
        }
        let estimate = |limit: usize, used: usize| {
            ((limit - used).saturating_mul(self.processed) / used.max(1)).saturating_add(1)
        };
        let target = estimate(self.page_bytes, self.event_bytes)
            .min(estimate(self.tx_limit - read, tx_bytes))
            .max(super::BG_SCAN_CONCURRENCY);
        (self.batch - self.processed)
            .min(self.processed * 2)
            .min(target)
    }
}

fn estimate_delete_tx_bytes(key: &[u8], latest_key_len: usize) -> usize {
    estimate_record_tx_bytes(key, latest_key_len).saturating_add(Tx::cost_atomic_op(
        storage_key_len_upper_bound(latest_key_len),
        VALUE_HEADER_LEN,
    ))
}

impl Mvcc {
    pub(crate) async fn put_lease(&self, expire_at_ms: i64) -> Result<i64, Error> {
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
                &(self, expire_at_ms),
                |tx, &(mvcc, expire_at_ms)| {
                    Box::pin(async move {
                        mvcc.fence_leader(tx).await?;
                        let record = LeaseRecord { revoking: false };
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
        lease: ExpiredLease,
        batch: usize,
        page_bytes: usize,
    ) -> Result<RevokeStep, Error> {
        let (step, _) = self
            .write_events(
                TxOp::LeaseRevoke,
                TxBudget::batch_op(),
                &lease,
                |mvcc, &lease, txn| {
                    Box::pin(mvcc.prepare_revoke_lease_step(txn, lease, batch, page_bytes))
                },
            )
            .await?;
        Ok(step)
    }

    /// Revokes one budgeted batch of lease attachments within `page_bytes` and `FDB_BATCH_TX_BYTES`.
    ///
    /// If attachments remain, marks `revoking = true` and pins the expiry index to
    /// [`LEASE_REVOKING_EXPIRY_MS`] (`0`) so new attachments conflict via OCC and failovers resume.
    async fn prepare_revoke_lease_step(
        &self,
        txn: &mut MvccTxn<'_>,
        lease: ExpiredLease,
        batch: usize,
        page_bytes: usize,
    ) -> Result<WriteStep<RevokeStep>, Error> {
        let ExpiredLease { id, expiry_ms } = lease;
        let commit = self.cluster.codec.to_commit(id);
        let layout = &self.cluster.layout;
        let record_key = layout.pack_lease_record_key(commit);

        let tx = txn.tx();
        let (rv, (), raw_record) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
            async { tx.get(&record_key, false).await.map_err(Error::from) },
        )?;
        let Some(raw_record) = raw_record else {
            return Ok(WriteStep::Done(RevokeStep::Done));
        };
        let record = LeaseRecord::decode(&raw_record, &record_key)?;
        txn.set_read_revision(self.cluster.codec.max_revision(rv));
        let more = self
            .revoke_attachments(txn, id, commit, batch, page_bytes)
            .await?;
        let expiry_key = |ms| layout.pack_lease_expiry_key(ms, commit);
        if !more {
            let current_expiry = if record.revoking {
                LEASE_REVOKING_EXPIRY_MS
            } else {
                expiry_ms
            };
            tx.clear(&record_key);
            tx.clear(&expiry_key(current_expiry));
            Ok(WriteStep::Commit(RevokeStep::Done))
        } else {
            if !record.revoking {
                tx.set(&record_key, &LeaseRecord { revoking: true }.encode());
                tx.clear(&expiry_key(expiry_ms));
                tx.set(&expiry_key(LEASE_REVOKING_EXPIRY_MS), &[]);
            }
            Ok(WriteStep::Commit(RevokeStep::Continue))
        }
    }

    async fn revoke_attachments(
        &self,
        txn: &mut MvccTxn<'_>,
        id: i64,
        commit: CommitVersion,
        batch: usize,
        page_bytes: usize,
    ) -> Result<bool, Error> {
        let layout = &self.cluster.layout;
        let tx = txn.tx();
        let (begin, end) = layout.lease_attachment_range(commit);
        let mut cursor = begin.clone();
        let mut budget = RevokeBudget::new(batch, page_bytes, begin.len());
        let more = loop {
            let limit = budget.next_limit(tx.estimated_bytes(), cursor.len());
            if limit == 0 {
                break true;
            }
            let rows = tx
                .get_range(
                    &RangeOption {
                        limit: Some(limit),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((cursor.as_slice(), end.as_slice()))
                    },
                    1,
                    false,
                )
                .await?;
            if rows.is_empty() {
                if rows.more() {
                    return Err(Error::data_loss(
                        "empty lease attachment batch with more",
                        &cursor,
                    ));
                }
                break false;
            }
            let mut taken = 0;
            while taken < rows.len() {
                let stop = (taken + REVOKE_LATEST_WINDOW).min(rows.len());
                let mut keys = Vec::with_capacity(stop - taken);
                for row in &rows[taken..stop] {
                    let key = layout.unpack_lease_attachment_key(commit, row.key())?;
                    let latest_key = layout.pack_latest_key(&key);
                    keys.push((key, latest_key));
                }
                let before = budget.processed;
                self.revoke_window(txn, id, keys, &mut budget).await?;
                taken += budget.processed - before;
                if taken < stop {
                    break;
                }
            }
            if taken > 0 {
                cursor = continue_key(rows[taken - 1].key());
            }
            if taken < rows.len() {
                break true;
            }
            if !rows.more() {
                break false;
            }
        };
        if budget.processed > 0 {
            tx.clear_range(&begin, &cursor);
        }
        Ok(more)
    }

    async fn revoke_window(
        &self,
        txn: &mut MvccTxn<'_>,
        id: i64,
        keys: Vec<(Bytes, Vec<u8>)>,
        budget: &mut RevokeBudget,
    ) -> Result<(), Error> {
        let tx = txn.tx();
        let mut estimated = tx.estimated_bytes()
            + keys
                .iter()
                .map(|(_, latest_key)| Tx::cost_read_conflict(latest_key.len()))
                .sum::<usize>();
        if budget.processed > 0
            && (estimated >= budget.tx_limit || budget.event_bytes >= budget.page_bytes)
        {
            return Ok(());
        }
        let mut candidates = Vec::with_capacity(keys.len());
        let mut records = stream::iter(keys)
            .map(|(key, latest_key)| async move {
                let raw = tx.get(&latest_key, false).await?;
                let latest = raw
                    .as_deref()
                    .map(|raw| LatestRecord::decode(raw, &key))
                    .transpose()?;
                Ok::<_, Error>((key, latest_key, latest))
            })
            .buffered(super::BG_SCAN_CONCURRENCY);
        while let Some((key, latest_key, latest)) = records.try_next().await? {
            if let Some(latest) = latest
                && latest.header.lease == id
                && let Some(meta) = latest.view(self.cluster.codec.to_revision(latest.mod_commit))
            {
                let event = estimated_event_bytes(key.len(), 0, Some(meta.raw_len as usize));
                estimated =
                    estimated.saturating_add(estimate_delete_tx_bytes(&key, latest_key.len()));
                if (budget.event_bytes > 0
                    && budget.event_bytes.saturating_add(event) > budget.page_bytes)
                    || (budget.processed > 0 && estimated > budget.tx_limit)
                {
                    break;
                }
                budget.event_bytes += event;
                candidates.push((key, latest_key, meta));
            }
            budget.processed += 1;
        }
        drop(records);
        let mut deletes = stream::iter(candidates)
            .map(|(key, latest_key, meta)| async move {
                let previous = self.previous_value(tx, &key, &meta, None).await?;
                Ok::<_, Error>((latest_key, previous))
            })
            .buffered(super::BG_SCAN_CONCURRENCY);
        while let Some((latest_key, previous)) = deletes.try_next().await? {
            txn.delete(&latest_key, previous)?;
        }
        Ok(())
    }
}
