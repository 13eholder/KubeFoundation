use std::collections::HashMap;

use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use super::write::MvccTxn;
use crate::Error;
use crate::command::REVOKE_EVENT_OVERHEAD_BYTES;
use crate::fdb::{
    MutationType, RangeOption, ReadOutcome, StepOutcome, StreamingMode, TxBudget, WritePolicy,
    WriteStep, run_at,
};
use crate::layout::{LatestRecord, LeaseRecord};
use crate::metrics::{TxOp, record_revision_current};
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

impl Mvcc {
    pub(crate) async fn put_lease(&self, ttl_secs: i64, expire_at_ms: i64) -> Result<i64, Error> {
        let mut writer = self
            .cluster
            .db
            .write_tx(TxOp::LeaseGrant, TxBudget::SinglePoint)?;
        loop {
            let res = run_at(writer.deadline(), async {
                let tx = writer.tx();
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
                Ok(WriteStep::Commit(()))
            })
            .await;
            match writer
                .step(WritePolicy::AtMostOnce, true, res, |_| {})
                .await?
            {
                StepOutcome::Retry => {}
                StepOutcome::Done(()) => unreachable!("lease grant always commits"),
                StepOutcome::CommitUnknown => {
                    writer.timeout();
                    return Err(Error::Timeout);
                }
                StepOutcome::Committed { evidence, .. } => {
                    let commit = evidence
                        .stamp()
                        .expect("at-most-once lease grant requires versionstamp");
                    let rev = self.cluster.codec.to_revision(commit);
                    self.commit_status.observe_committed(rev);
                    record_revision_current(rev);
                    return Ok(rev);
                }
            }
        }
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
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::LeaseLoad, TxBudget::Unbounded)?;
        let rows = loop {
            let res = run_at(reader.deadline(), async {
                reader
                    .tx()
                    .get_range(
                        &RangeOption {
                            limit: Some(self.config.scan_batch),
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((begin, end.as_slice()))
                        },
                        1,
                        true,
                    )
                    .await
                    .map_err(Error::from)
            })
            .await;
            if let ReadOutcome::Done(rows) = reader.step(res).await? {
                break rows;
            }
        };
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

    pub(crate) async fn load_all_leases(&self) -> Result<HashMap<i64, LeaseRecord>, Error> {
        let mut leases = HashMap::new();
        let mut cursor = None;
        loop {
            let page = self.load_leases(cursor.as_deref()).await?;
            for (id, record) in page.leases {
                leases.insert(id, record);
            }
            if page.next.is_none() {
                break;
            }
            cursor = page.next;
        }
        Ok(leases)
    }

    pub(crate) async fn mark_lease_revoking(&self, id: i64) -> Result<(), Error> {
        let key = self
            .cluster
            .layout
            .pack_lease_record_key(self.cluster.codec.versionstamp(id));
        let mut writer = self
            .cluster
            .db
            .write_tx(TxOp::LeaseMarkRevoking, TxBudget::SinglePoint)?;
        loop {
            let res = run_at(writer.deadline(), async {
                let tx = writer.tx();
                let ((), raw) = futures::try_join!(self.fence_leader(tx), async {
                    tx.get(&key, false).await.map_err(Error::from)
                })?;
                let Some(raw) = raw else {
                    return Ok(WriteStep::Done(()));
                };
                let mut record = LeaseRecord::decode(&raw)?;
                if record.revoking {
                    return Ok(WriteStep::Done(()));
                }
                record.revoking = true;
                tx.set(&key, &record.encode());
                Ok(WriteStep::Commit(()))
            })
            .await;
            match writer
                .step(WritePolicy::ReplaySafe, false, res, |_| {})
                .await?
            {
                StepOutcome::Retry => {}
                StepOutcome::Done(()) | StepOutcome::Committed { .. } => return Ok(()),
                StepOutcome::CommitUnknown => {
                    writer.timeout();
                    return Err(Error::Timeout);
                }
            }
        }
    }

    pub(crate) async fn delete_lease(&self, id: i64) -> Result<(), Error> {
        let key = self
            .cluster
            .layout
            .pack_lease_record_key(self.cluster.codec.versionstamp(id));
        let mut writer = self
            .cluster
            .db
            .write_tx(TxOp::LeaseDelete, TxBudget::SinglePoint)?;
        loop {
            let res = run_at(writer.deadline(), async {
                let tx = writer.tx();
                self.fence_leader(tx).await?;
                tx.clear(&key);
                Ok(WriteStep::Commit(()))
            })
            .await;
            match writer
                .step(WritePolicy::ReplaySafe, false, res, |_| {})
                .await?
            {
                StepOutcome::Retry => {}
                StepOutcome::Done(()) | StepOutcome::Committed { .. } => return Ok(()),
                StepOutcome::CommitUnknown => {
                    writer.timeout();
                    return Err(Error::Timeout);
                }
            }
        }
    }

    pub(crate) async fn revoke_page(
        &self,
        id: i64,
        batch: usize,
        page_bytes: usize,
    ) -> Result<RevokeStep, Error> {
        let commit = self.cluster.codec.versionstamp(id);
        let committed = self
            .write_events(
                TxOp::LeaseRevokePage,
                WritePolicy::ReplaySafe,
                TxBudget::Unbounded,
                &(id, commit, batch, page_bytes),
                |mvcc, &(id, commit, batch, page_bytes), txn| {
                    Box::pin(mvcc.prepare_revoke_page(txn, id, commit, batch, page_bytes))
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
        page_bytes: usize,
    ) -> Result<WriteStep<RevokeStep>, Error> {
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
                return Ok(WriteStep::Done(RevokeStep::Done));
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
        Ok(WriteStep::Commit(if more || truncated {
            RevokeStep::Continue
        } else {
            RevokeStep::Done
        }))
    }
}
