use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use super::write::MvccTxn;
use crate::Error;
use crate::command::REVOKE_EVENT_OVERHEAD_BYTES;
use crate::fdb::{
    MutationType, NoopHook, RangeOption, StampedResult, StreamingMode, TxBudget, WriteStep,
};
use crate::layout::{LEASE_REVOKING_EXPIRY_MS, LatestRecord, LeaseRecord};
use crate::metrics::{TxOp, record_revision_current};
use crate::rev::CommitVersion;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExpiredLeases {
    Expired(Vec<ExpiredLease>),
    NextExpiry(Option<i64>),
}

impl Mvcc {
    pub(crate) async fn put_lease(&self, ttl_secs: i64, expire_at_ms: i64) -> Result<i64, Error> {
        if expire_at_ms <= LEASE_REVOKING_EXPIRY_MS {
            return Err(Error::Invalid("lease expiry must be positive"));
        }
        let mut hook = NoopHook;
        let res = self
            .cluster
            .db
            .write_stamped(
                TxOp::LeaseGrant,
                TxBudget::SinglePoint,
                &(self, ttl_secs, expire_at_ms),
                &mut hook,
                |tx, &(mvcc, ttl_secs, expire_at_ms)| {
                    Box::pin(async move {
                        futures::try_join!(
                            async { tx.get_read_version().await.map_err(Error::from) },
                            mvcc.fence_leader(tx),
                        )?;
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
            StampedResult::Done(()) => unreachable!("lease grant always commits"),
            StampedResult::Committed { commit, .. } => {
                let rev = self.cluster.codec.to_revision(commit);
                self.commit_tracker.observe_committed(rev);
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
        let (expired_begin, expired_end) = self.cluster.layout.lease_expired_range(now_ms);
        let (unexpired_begin, unexpired_end) = self.cluster.layout.lease_unexpired_range(now_ms);
        self.cluster
            .db
            .read(
                TxOp::LeaseFindExpired,
                TxBudget::SinglePoint,
                &(
                    self,
                    expired_begin.as_slice(),
                    expired_end.as_slice(),
                    unexpired_begin.as_slice(),
                    unexpired_end.as_slice(),
                    limit,
                ),
                |tx, &(mvcc, expired_begin, expired_end, unexpired_begin, unexpired_end, limit)| {
                    Box::pin(async move {
                        let rows = tx
                            .get_range(
                                &RangeOption {
                                    limit: Some(limit),
                                    mode: StreamingMode::WantAll,
                                    ..RangeOption::from((expired_begin, expired_end))
                                },
                                1,
                                true,
                            )
                            .await?;
                        if !rows.is_empty() {
                            let mut expired = Vec::with_capacity(rows.len());
                            for row in rows.iter() {
                                let (expiry_ms, commit) =
                                    mvcc.cluster.layout.unpack_lease_expiry_key(row.key())?;
                                let id = mvcc.cluster.codec.to_revision(commit);
                                expired.push(ExpiredLease { id, expiry_ms });
                            }
                            return Ok(ExpiredLeases::Expired(expired));
                        }
                        let next_rows = tx
                            .get_range(
                                &RangeOption {
                                    limit: Some(1),
                                    mode: StreamingMode::Exact,
                                    ..RangeOption::from((unexpired_begin, unexpired_end))
                                },
                                1,
                                true,
                            )
                            .await?;
                        let next_expiry_ms = if let Some(row) = next_rows.iter().next() {
                            let (expiry_ms, _) =
                                mvcc.cluster.layout.unpack_lease_expiry_key(row.key())?;
                            Some(expiry_ms)
                        } else {
                            None
                        };
                        Ok(ExpiredLeases::NextExpiry(next_expiry_ms))
                    })
                },
            )
            .await
    }

    pub(crate) async fn revoke_lease_step(
        &self,
        lease: &mut ExpiredLease,
        batch: usize,
        page_bytes: usize,
    ) -> Result<RevokeStep, Error> {
        let id = lease.id;
        let expiry_ms = lease.expiry_ms;
        let commit = self.cluster.codec.versionstamp(id);
        let committed = self
            .write_events(
                TxOp::LeaseRevoke,
                TxBudget::batch_op(),
                &(id, commit, expiry_ms, batch, page_bytes),
                |mvcc, &(id, commit, expiry_ms, batch, page_bytes), txn| {
                    Box::pin(
                        mvcc.prepare_revoke_lease_step(
                            txn, id, commit, expiry_ms, batch, page_bytes,
                        ),
                    )
                },
            )
            .await?;
        if committed.value == RevokeStep::Continue {
            lease.expiry_ms = LEASE_REVOKING_EXPIRY_MS;
        }
        Ok(committed.value)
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

        let (rv, more, records) = {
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

            let mut record = LeaseRecord::decode(&raw_record, &record_key)?;
            if !record.revoking {
                if expiry_ms != record.expire_at_ms {
                    return Err(Error::data_loss("lease expiry index mismatch", &expiry_key));
                }
                record.revoking = true;
                tx.set(&record_key, &record.encode());
                tx.clear(&expiry_key);
                tx.set(&revoking_expiry_key, &[]);
                return Ok(WriteStep::Commit(RevokeStep::Continue));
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
            let records = stream::iter(keys)
                .map(|key| async move {
                    let raw = tx
                        .get(&self.cluster.layout.pack_latest_key(&key), false)
                        .await?;
                    let latest = raw
                        .as_deref()
                        .map(|raw| LatestRecord::decode(raw, &key))
                        .transpose()?;
                    Ok::<_, Error>((key, latest))
                })
                .buffered(super::BG_SCAN_CONCURRENCY)
                .try_collect::<Vec<_>>()
                .await?;
            (rv, more, records)
        };

        txn.set_read_version(rv);
        let mut deleted = 0usize;
        let mut est_bytes = 0usize;
        let mut truncated = false;
        for (key, current) in records {
            if let Some(record) = current
                && !record.is_tombstone()
                && record.header.lease == id
            {
                let est = key
                    .len()
                    .saturating_mul(2)
                    .saturating_add(record.header.raw_len as usize)
                    .saturating_add(REVOKE_EVENT_OVERHEAD_BYTES);
                if deleted > 0 && est_bytes + est > page_bytes {
                    truncated = true;
                    break;
                }
                est_bytes += est;
                deleted += 1;
                txn.delete(&key, &record)?;
            } else {
                txn.detach(id, &key);
            }
        }
        if !more && !truncated {
            txn.tx().clear(&record_key);
            txn.tx().clear(&revoking_expiry_key);
            Ok(WriteStep::Commit(RevokeStep::Done))
        } else {
            Ok(WriteStep::Commit(RevokeStep::Continue))
        }
    }
}
