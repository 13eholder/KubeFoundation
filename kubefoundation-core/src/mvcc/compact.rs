use std::collections::HashMap;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use crate::Error;
use crate::fdb::{RangeOption, StreamingMode, Tx, TxBudget, WritePolicy, WriteStep};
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
        let res = self
            .cluster
            .db
            .write(
                TxOp::Compact,
                WritePolicy::AtMostOnce,
                TxBudget::SinglePoint,
                &(self, revision),
                |tx, &(mvcc, revision)| {
                    Box::pin(async move {
                        mvcc.prepare_compact(tx, revision)
                            .await
                            .map(WriteStep::Commit)
                    })
                },
            )
            .await?;
        self.advance_compact_revision(revision);
        Ok(res.value)
    }

    pub(crate) async fn compact_revision(&self) -> Result<i64, Error> {
        self.cluster
            .db
            .read(
                TxOp::CompactRevision,
                TxBudget::SinglePoint,
                self,
                |tx, mvcc| Box::pin(mvcc.refresh_compact_revision(tx, true)),
            )
            .await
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
        let res = self
            .cluster
            .db
            .write(
                TxOp::CompactReclaim,
                WritePolicy::ReplaySafe,
                TxBudget::batch_op(),
                &(self, start, end.as_slice()),
                |tx, &(mvcc, start, end)| {
                    Box::pin(async move {
                        match mvcc.prepare_reclaim_bucket(tx, start, end).await? {
                            BucketStep::Done => Ok(WriteStep::Done(None)),
                            BucketStep::Cleared(next) => Ok(WriteStep::Commit(Some(next))),
                        }
                    })
                },
            )
            .await;
        match res {
            Ok(written) => match written.value {
                None => Ok(None),
                Some(next) => {
                    record_compactor_batch(ReclaimOutcome::Ok);
                    Ok(next)
                }
            },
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
