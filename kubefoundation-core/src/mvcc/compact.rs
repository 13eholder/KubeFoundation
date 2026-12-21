// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::Mvcc;
use crate::Error;
use crate::fdb::{
    FDB_BATCH_TX_BYTES, RangeOption, StreamingMode, TransactionOption, Tx, TxBudget, TxOp,
    WritePolicy, WriteStep,
};
use crate::layout::{
    ChangeRecord, LatestRecord, Meta, OP_DELETE, encode_i64, encoded_key_len,
    storage_key_len_upper_bound,
};
use crate::metrics::{ReclaimOutcome, record_compactor_batch};
use crate::rev::CommitVersion;
use crate::util::continue_key;

const COMPACT_SPLIT_BYTES: i64 = 512 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReclaimStep {
    Empty,
    Done { rows: usize },
    More { rows: usize, next_cursor: Vec<u8> },
}

struct ReclaimKey {
    clear_through: CommitVersion,
    delete_latest: bool,
}

impl ReclaimKey {
    fn cost(&self, bound: usize) -> usize {
        let values = Tx::cost_clear_range(bound, bound);
        if self.delete_latest {
            values + Tx::cost_read_conflict(bound) + Tx::cost_clear(bound)
        } else {
            values
        }
    }
}

struct ReclaimBatch {
    keys: HashMap<Bytes, ReclaimKey>,
    bytes: usize,
    rows: usize,
}

impl ReclaimBatch {
    fn new(bytes: usize) -> Self {
        Self {
            keys: HashMap::new(),
            bytes,
            rows: 0,
        }
    }

    fn try_add(&mut self, commit: CommitVersion, change: ChangeRecord) -> bool {
        let entry = self.keys.entry(change.key);
        let old = match &entry {
            Entry::Occupied(entry) => Some(entry.get()),
            Entry::Vacant(_) => None,
        };
        let delete_latest = change.op == OP_DELETE;
        // Deletes reclaim through their own commit (and check tombstone cleanup); puts reclaim
        // only through `prev_commit` so the newer live version remains intact.
        let through = if delete_latest {
            commit
        } else {
            change.prev_commit
        };
        let next = ReclaimKey {
            clear_through: old.map_or(through, |key| key.clear_through.max(through)),
            delete_latest,
        };
        let mut bytes = self.bytes;
        if next.clear_through != CommitVersion::ZERO
            && old.is_none_or(|key| key.delete_latest != delete_latest)
        {
            let bound = storage_key_len_upper_bound(encoded_key_len(entry.key()));
            bytes = bytes - old.map_or(0, |key| key.cost(bound)) + next.cost(bound);
        }
        if self.rows > 0 && bytes > FDB_BATCH_TX_BYTES {
            return false;
        }
        if next.clear_through != CommitVersion::ZERO {
            entry.insert_entry(next);
        }
        self.bytes = bytes;
        self.rows += 1;
        true
    }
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

        let layout = &self.cluster.layout;
        let clear_end_len = end.len().max(batch[0].key().len() + 1);
        let mut reclaim = ReclaimBatch::new(
            tx.estimated_bytes() + Tx::cost_clear_range(cursor.len(), clear_end_len),
        );
        for row in batch.iter() {
            let (commit, _) = layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value(), row.key())?;
            if !reclaim.try_add(commit, change) {
                break;
            }
        }

        let deletes = reclaim.keys.into_iter().filter_map(|(key, plan)| {
            let (begin, _) = layout.value_range(&key);
            let (_, end) = layout.value_version_range(&key, plan.clear_through);
            tx.clear_range(&begin, &end);
            plan.delete_latest.then_some((key, plan.clear_through))
        });
        stream::iter(deletes)
            .map(|(key, delete_commit)| async move {
                let latest_key = layout.pack_latest_key(&key);
                // Non-snapshot check ensures a key recreated after `compact_revision` is never cleared.
                if let Some(raw) = tx.get(&latest_key, false).await? {
                    let latest = LatestRecord::decode(&raw, &key)?;
                    if latest.is_tombstone() && latest.mod_commit == delete_commit {
                        tx.clear(&latest_key);
                    }
                }
                Ok::<_, Error>(())
            })
            .buffer_unordered(super::BG_SCAN_CONCURRENCY)
            .try_collect::<()>()
            .await?;

        let taken_rows = reclaim.rows;
        let step = if taken_rows < batch.len() || batch.more() {
            ReclaimStep::More {
                rows: taken_rows,
                next_cursor: continue_key(batch[taken_rows - 1].key()),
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

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(super) async fn prepare_reclaim_for_test(
        &self,
        tx: &Tx,
        cursor: &[u8],
        end: &[u8],
    ) -> Result<ReclaimStep, Error> {
        self.prepare_reclaim_range(tx, cursor, end).await
    }
}

#[cfg(test)]
#[path = "../../tests/unit/compact.rs"]
mod tests;
