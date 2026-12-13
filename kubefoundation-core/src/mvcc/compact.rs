use std::collections::HashMap;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use crate::Error;
use crate::fdb::{
    FDB_BATCH_TX_BYTES, RangeOption, StreamingMode, TransactionOption, Tx, TxBudget, WritePolicy,
    WriteStep,
};
use crate::layout::{ChangeRecord, LatestRecord, Meta, OP_DELETE, encode_i64, encoded_key_len};
use crate::metrics::{ReclaimOutcome, TxOp, record_compactor_batch};
use crate::rev::CommitVersion;
use crate::util::continue_key;

const COMPACT_SPLIT_BYTES: i64 = 512 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReclaimStep {
    Empty,
    Done { rows: usize },
    More { rows: usize, next_cursor: Vec<u8> },
}

impl Mvcc {
    pub(crate) const COMPACT_BATCH: usize = 256;

    pub(crate) async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let current = self
            .cluster
            .db
            .write(
                TxOp::Compact,
                WritePolicy::AtMostOnce,
                TxBudget::Op,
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
        Ok(current)
    }

    pub(crate) async fn compact_revision(&self) -> Result<i64, Error> {
        if self.fence.is_lost() {
            return Err(Error::LeadershipLost);
        }
        self.cluster
            .db
            .read(TxOp::CompactRevision, TxBudget::Op, self, |tx, mvcc| {
                Box::pin(async move {
                    let ((), compact) = futures::try_join!(
                        mvcc.fence_read(tx),
                        super::read_meta(tx, &mvcc.cluster.layout, Meta::CompactRevision, true),
                    )?;
                    mvcc.advance_compact_revision(compact);
                    Ok(compact)
                })
            })
            .await
    }

    pub(crate) async fn compact_subranges(
        &self,
        compact: i64,
        split: bool,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
        if compact <= 0 {
            return Ok(Vec::new());
        }
        let end_commit = self.cluster.codec.to_commit(compact);
        let (begin, end) = self.cluster.layout.change_compact_range(end_commit);
        if !split {
            return Ok(vec![(begin, end)]);
        }
        self.cluster
            .db
            .read(
                TxOp::CompactReclaim,
                TxBudget::Op,
                &(self, begin.as_slice(), end.as_slice()),
                |tx, &(mvcc, begin, end)| {
                    Box::pin(async move {
                        let ((), split_keys) = futures::try_join!(mvcc.fence_read(tx), async {
                            tx.get_range_split_points(begin, end, COMPACT_SPLIT_BYTES)
                                .await
                                .map_err(Error::from)
                        },)?;
                        let subranges = {
                            let raw_points: Vec<&[u8]> =
                                split_keys.iter().map(|k| k.key()).collect();
                            super::range::build_subranges(begin, end, &raw_points)
                        };
                        drop(split_keys);
                        Ok(subranges)
                    })
                },
            )
            .await
    }

    pub(crate) async fn reclaim_step(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<ReclaimStep, Error> {
        if start >= end {
            return Ok(ReclaimStep::Empty);
        }
        let res = self
            .cluster
            .db
            .write(
                TxOp::CompactReclaim,
                WritePolicy::ReplaySafe,
                TxBudget::batch_op(),
                &(self, start, end),
                |tx, &(mvcc, start, end)| {
                    Box::pin(async move {
                        match mvcc.prepare_reclaim_range(tx, start, end).await? {
                            ReclaimStep::Empty => Ok(WriteStep::Done(ReclaimStep::Empty)),
                            step => Ok(WriteStep::Commit(step)),
                        }
                    })
                },
            )
            .await;
        match res {
            Ok(ReclaimStep::Empty) => Ok(ReclaimStep::Empty),
            Ok(step) => {
                record_compactor_batch(ReclaimOutcome::Ok);
                Ok(step)
            }
            Err(err) => {
                record_compactor_batch(ReclaimOutcome::Error);
                Err(err)
            }
        }
    }

    async fn prepare_reclaim_range(
        &self,
        tx: &Tx,
        cursor: &[u8],
        end: &[u8],
    ) -> Result<ReclaimStep, Error> {
        tx.set_option(TransactionOption::PriorityBatch)?;
        let ((), batch) = futures::try_join!(self.fence_leader(tx), async {
            tx.get_range(
                &RangeOption {
                    limit: Some(Self::COMPACT_BATCH),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((cursor, end))
                },
                1,
                false,
            )
            .await
            .map_err(Error::from)
        })?;
        if batch.is_empty() {
            return Ok(ReclaimStep::Empty);
        }

        let tx_base_bytes = tx
            .estimated_bytes()
            .saturating_add(Tx::cost_clear_range(cursor.len(), end.len()));
        let mut pending_bytes = 0usize;
        let mut taken_rows = 0usize;
        let mut truncated = false;
        let mut last_row_key: Option<Vec<u8>> = None;
        let mut clear_values: HashMap<Bytes, CommitVersion> = HashMap::new();
        let mut delete_candidates: HashMap<Bytes, CommitVersion> = HashMap::new();
        for row in batch.iter() {
            let (commit, _) = self.cluster.layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value(), row.key())?;
            let needs_value_clear = (!change.prev_tombstone
                && change.prev_commit != CommitVersion::ZERO)
                || change.op == OP_DELETE;
            let mut delta = 0usize;
            if needs_value_clear && !clear_values.contains_key(&change.key) {
                let ekey = encoded_key_len(&change.key);
                delta = delta.saturating_add(Tx::cost_clear_range(
                    ekey.saturating_add(32),
                    ekey.saturating_add(48),
                ));
            }
            if change.op == OP_DELETE && !delete_candidates.contains_key(&change.key) {
                let latest_len = encoded_key_len(&change.key).saturating_add(32);
                delta = delta
                    .saturating_add(Tx::cost_read_conflict(latest_len))
                    .saturating_add(Tx::cost_clear(latest_len));
            }
            if taken_rows > 0
                && tx_base_bytes
                    .saturating_add(pending_bytes)
                    .saturating_add(delta)
                    > FDB_BATCH_TX_BYTES
            {
                truncated = true;
                break;
            }
            pending_bytes = pending_bytes.saturating_add(delta);
            taken_rows += 1;
            last_row_key = Some(row.key().to_vec());
            if !change.prev_tombstone && change.prev_commit != CommitVersion::ZERO {
                clear_values
                    .entry(change.key.clone())
                    .and_modify(|max| {
                        if change.prev_commit > *max {
                            *max = change.prev_commit;
                        }
                    })
                    .or_insert(change.prev_commit);
            }
            if change.op == OP_DELETE {
                clear_values
                    .entry(change.key.clone())
                    .and_modify(|max| {
                        if commit > *max {
                            *max = commit;
                        }
                    })
                    .or_insert(commit);
                delete_candidates.insert(change.key, commit);
            } else {
                delete_candidates.remove(&change.key);
            }
        }

        for (key, max_commit) in clear_values {
            let (val_begin, _) = self.cluster.layout.value_range(&key);
            let (_, val_end) = self.cluster.layout.value_version_range(&key, max_commit);
            tx.clear_range(&val_begin, &val_end);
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

        let step = if truncated || batch.more() {
            let last = last_row_key
                .as_deref()
                .ok_or_else(|| Error::data_loss("empty compact batch with more", cursor))?;
            ReclaimStep::More {
                rows: taken_rows,
                next_cursor: continue_key(last).to_vec(),
            }
        } else {
            ReclaimStep::Done { rows: taken_rows }
        };
        let clear_end = match &step {
            ReclaimStep::More { next_cursor, .. } => next_cursor.as_slice(),
            ReclaimStep::Done { .. } | ReclaimStep::Empty => end,
        };
        tx.clear_range(cursor, clear_end);
        Ok(step)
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
