use std::time::{SystemTime, UNIX_EPOCH};

use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use super::write::{MvccTxn, Plan, Protocol};
use crate::Error;
use crate::fdb::{MutationType, RangeOption, StreamingMode, TxBudget};
use crate::layout::{LatestRecord, LeaseRecord};
use crate::metrics::TxOp;
use crate::rev::CommitVersion;
use crate::util::continue_key;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RevokeStep {
    Continue,
    Done,
}

pub(crate) struct LeasePage {
    pub(crate) leases: Vec<(i64, LeaseRecord)>,
    pub(crate) next: Option<Vec<u8>>,
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock precedes Unix epoch")
        .as_millis()
        .try_into()
        .expect("Unix milliseconds fit i64")
}

impl Mvcc {
    pub(crate) async fn put_lease(&self, ttl_secs: i64, expire_at_ms: i64) -> Result<i64, Error> {
        let committed = self
            .write(
                TxOp::LeaseGrant,
                Protocol::AtMostOnce {
                    needs_versionstamp: true,
                    notify_committed: false,
                },
                TxBudget::SinglePoint,
                &(ttl_secs, expire_at_ms),
                |mvcc, &(ttl_secs, expire_at_ms), txn| {
                    Box::pin(mvcc.prepare_put_lease(txn, ttl_secs, expire_at_ms))
                },
            )
            .await?;
        Ok(committed
            .revision
            .expect("at-most-once lease grant requires revision"))
    }

    pub(super) async fn prepare_put_lease(
        &self,
        txn: &mut MvccTxn<'_>,
        ttl_secs: i64,
        expire_at_ms: i64,
    ) -> Result<Plan<()>, Error> {
        let tx = txn.tx();
        futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
        )?;
        let record = LeaseRecord {
            ttl_secs,
            expire_at_ms,
            revoking: false,
        };
        tx.atomic_op(
            &self.cluster.layout.pack_lease_record_versionstamped_key(),
            &record.encode(),
            MutationType::SetVersionstampedKey,
        );
        Ok(Plan::Commit(()))
    }

    pub(crate) async fn load_leases(&self, cursor: Option<&[u8]>) -> Result<LeasePage, Error> {
        let (begin, end) = self.cluster.layout.lease_record_range();
        let begin = cursor.unwrap_or(&begin);
        if begin >= end.as_slice() {
            return Ok(LeasePage {
                leases: Vec::new(),
                next: None,
            });
        }
        let rows = self
            .cluster
            .db
            .read(TxOp::LeaseLoad, TxBudget::Unbounded, |tx| {
                let end = end.as_slice();
                async move {
                    tx.get_range(
                        &RangeOption {
                            limit: Some(self.config.scan_batch),
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((begin, end))
                        },
                        1,
                        true,
                    )
                    .await
                    .map_err(Error::from)
                }
            })
            .await?;
        let next = if rows.more() {
            Some(continue_key(rows.last().expect("nonempty lease page with more").key()).to_vec())
        } else {
            None
        };
        let mut leases = Vec::with_capacity(rows.len());
        for row in rows.iter() {
            let commit = self.cluster.layout.unpack_lease_record_key(row.key())?;
            let id = self.cluster.codec.to_revision(commit);
            let record = LeaseRecord::decode(row.value())?;
            leases.push((id, record));
        }
        Ok(LeasePage { leases, next })
    }

    pub(crate) async fn mark_lease_revoking(&self, id: i64) -> Result<(), Error> {
        self.write(
            TxOp::LeaseMarkRevoking,
            Protocol::Idempotent {
                notify_committed: false,
            },
            TxBudget::SinglePoint,
            &id,
            |mvcc, &id, txn| {
                Box::pin(async move {
                    let tx = txn.tx();
                    let key = mvcc
                        .cluster
                        .layout
                        .pack_lease_record_key(mvcc.cluster.codec.versionstamp(id));
                    let ((), raw) = futures::try_join!(mvcc.fence_leader(tx), async {
                        tx.get(&key, false).await.map_err(Error::from)
                    })?;
                    let Some(raw) = raw else {
                        return Ok(Plan::Done(()));
                    };
                    let mut record = LeaseRecord::decode(&raw)?;
                    if record.revoking {
                        return Ok(Plan::Done(()));
                    }
                    record.revoking = true;
                    tx.set(&key, &record.encode());
                    Ok(Plan::Commit(()))
                })
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_lease(&self, id: i64) -> Result<(), Error> {
        self.write(
            TxOp::LeaseDelete,
            Protocol::Idempotent {
                notify_committed: false,
            },
            TxBudget::SinglePoint,
            &id,
            |mvcc, &id, txn| {
                Box::pin(async move {
                    let tx = txn.tx();
                    mvcc.fence_leader(tx).await?;
                    let commit = mvcc.cluster.codec.versionstamp(id);
                    tx.clear(&mvcc.cluster.layout.pack_lease_record_key(commit));
                    Ok(Plan::Commit(()))
                })
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn revoke_page(&self, id: i64, batch: usize) -> Result<RevokeStep, Error> {
        let commit = self.cluster.codec.versionstamp(id);
        let committed = self
            .write(
                TxOp::LeaseRevokePage,
                Protocol::Idempotent {
                    notify_committed: true,
                },
                TxBudget::Unbounded,
                &(id, commit, batch),
                |mvcc, &(id, commit, batch), txn| {
                    Box::pin(mvcc.prepare_revoke_page(txn, id, commit, batch))
                },
            )
            .await?;
        Ok(committed.value)
    }

    async fn prepare_revoke_page(
        &self,
        txn: &mut MvccTxn<'_>,
        id: i64,
        commit: CommitVersion,
        batch: usize,
    ) -> Result<Plan<RevokeStep>, Error> {
        const REVOKE_EVENT_OVERHEAD: usize = 96;

        let (rv, more, records) = {
            let tx = txn.tx();
            let (rv, ()) = futures::try_join!(
                async { tx.get_read_version().await.map_err(Error::from) },
                self.fence_leader(tx),
            )?;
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
            if rows.is_empty() {
                return Ok(Plan::Done(RevokeStep::Done));
            }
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
                    let latest = raw.as_deref().map(LatestRecord::decode).transpose()?;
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
                    .saturating_add(REVOKE_EVENT_OVERHEAD);
                if deleted > 0 && est_bytes + est > self.revoke_page_bytes {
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
        Ok(Plan::Commit(if more || truncated {
            RevokeStep::Continue
        } else {
            RevokeStep::Done
        }))
    }
}
