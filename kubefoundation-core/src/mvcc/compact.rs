use std::collections::HashMap;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use crate::Error;
use crate::fdb::{
    RangeOption, ReadOutcome, StepOutcome, StreamingMode, Tx, TxBudget, WritePolicy, WriteStep,
    run_at,
};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, LatestRecord, Meta, OP_DELETE, encode_i64};
use crate::metrics::{ReclaimOutcome, TxOp, record_compactor_batch};
use crate::rev::CommitVersion;
use crate::util::continue_key;

enum BucketStep {
    Done,
    Cleared(Option<Vec<u8>>),
}

impl Mvcc {
    pub(crate) async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let mut writer = self
            .cluster
            .db
            .write_tx(TxOp::Compact, TxBudget::SinglePoint)?;
        let current = loop {
            let res = run_at(
                writer.deadline(),
                self.prepare_compact(writer.tx(), revision),
            )
            .await
            .map(WriteStep::Commit);
            match writer
                .step(WritePolicy::AtMostOnce, false, res, |_| {})
                .await?
            {
                StepOutcome::Retry => {}
                StepOutcome::Done(current) | StepOutcome::Committed { value: current, .. } => {
                    break current;
                }
                StepOutcome::CommitUnknown => {
                    writer.timeout();
                    return Err(Error::Timeout);
                }
            }
        };
        self.advance_compact_revision(revision);
        Ok(current)
    }

    pub(crate) async fn compact_revision(&self) -> Result<i64, Error> {
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::Compact, TxBudget::SinglePoint)?;
        loop {
            let res = run_at(
                reader.deadline(),
                self.refresh_compact_revision(reader.tx(), true),
            )
            .await;
            if let ReadOutcome::Done(compact) = reader.step(res).await? {
                return Ok(compact);
            }
        }
    }

    pub(crate) fn change_buckets(&self) -> usize {
        CHANGE_BUCKETS as usize
    }

    pub(crate) async fn reclaim_step(
        &self,
        bucket: i64,
        cursor: Option<&[u8]>,
        compact: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        if compact <= 0 {
            return Ok(None);
        }
        let end_commit = self.cluster.codec.versionstamp(compact);
        let (begin, end) = self
            .cluster
            .layout
            .change_bucket_compact_range(bucket, end_commit);
        let start = cursor.unwrap_or(&begin);
        let mut writer = self
            .cluster
            .db
            .write_tx(TxOp::CompactReclaim, TxBudget::Unbounded)?;
        let res = loop {
            let res = run_at(
                writer.deadline(),
                self.prepare_reclaim_bucket(writer.tx(), start, &end),
            )
            .await
            .map(|step| match step {
                BucketStep::Done => WriteStep::Done(None),
                BucketStep::Cleared(next) => WriteStep::Commit(Some(next)),
            });
            match writer
                .step(WritePolicy::ReplaySafe, false, res, |_| {})
                .await
            {
                Ok(StepOutcome::Retry) => {}
                Ok(StepOutcome::Done(val)) | Ok(StepOutcome::Committed { value: val, .. }) => {
                    break Ok(val);
                }
                Ok(StepOutcome::CommitUnknown) => {
                    writer.timeout();
                    break Err(Error::Timeout);
                }
                Err(err) => break Err(err),
            }
        };
        match res {
            Ok(None) => Ok(None),
            Ok(Some(next)) => {
                record_compactor_batch(ReclaimOutcome::Ok);
                Ok(next)
            }
            Err(err) => {
                record_compactor_batch(ReclaimOutcome::Error);
                Err(err)
            }
        }
    }

    async fn prepare_reclaim_bucket(
        &self,
        tx: &Tx,
        cursor: &[u8],
        end: &[u8],
    ) -> Result<BucketStep, Error> {
        self.fence_leader(tx).await?;
        let batch = tx
            .get_range(
                &RangeOption {
                    limit: Some(self.config.compact_batch),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((cursor, end))
                },
                1,
                false,
            )
            .await?;
        if batch.is_empty() {
            return Ok(BucketStep::Done);
        }

        let mut delete_candidates: HashMap<Bytes, CommitVersion> = HashMap::new();
        for row in batch.iter() {
            let (_, commit, _) = self.cluster.layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value(), row.key())?;
            if !change.prev_tombstone && change.prev_commit != CommitVersion::ZERO {
                let (val_begin, val_end) = self
                    .cluster
                    .layout
                    .value_version_range(&change.key, change.prev_commit);
                tx.clear_range(&val_begin, &val_end);
            }
            if change.op == OP_DELETE {
                let (val_begin, val_end) =
                    self.cluster.layout.value_version_range(&change.key, commit);
                tx.clear_range(&val_begin, &val_end);
                delete_candidates.insert(change.key, commit);
            } else {
                delete_candidates.remove(&change.key);
            }
        }

        let doomed = stream::iter(delete_candidates)
            .map(|(key, delete_commit)| async move {
                let latest_key = self.cluster.layout.pack_latest_key(&key);
                let Some(raw) = tx.get(&latest_key, false).await? else {
                    return Ok::<_, Error>(None);
                };
                let latest = LatestRecord::decode(&raw, &key)?;
                Ok(
                    (latest.is_tombstone() && latest.mod_commit == delete_commit)
                        .then_some(latest_key),
                )
            })
            .buffered(super::BG_SCAN_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;

        for latest_key in doomed.into_iter().flatten() {
            tx.clear(&latest_key);
        }

        let next = if batch.more() {
            let last = batch
                .last()
                .ok_or_else(|| Error::data_loss("empty compact batch with more", cursor))?;
            Some(continue_key(last.key()).to_vec())
        } else {
            None
        };
        let clear_end = next.as_deref().unwrap_or(end);
        tx.clear_range(cursor, clear_end);
        Ok(BucketStep::Cleared(next))
    }

    pub(super) async fn prepare_compact(&self, tx: &Tx, revision: i64) -> Result<i64, Error> {
        let (read_version, (), compact) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
            self.refresh_compact_revision(tx, false),
        )?;
        let current = self.cluster.codec.max_revision(read_version);
        if revision > current {
            return Err(Error::FutureRevision);
        }
        if revision <= compact {
            return Err(Error::Compacted);
        }
        tx.set(
            &self.cluster.layout.pack_meta_key(Meta::CompactRevision),
            &encode_i64(revision),
        );
        Ok(current)
    }
}
