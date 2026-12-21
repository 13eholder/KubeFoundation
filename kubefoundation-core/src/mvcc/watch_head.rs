// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::Mvcc;
use crate::Error;
use crate::fdb::{StampedWrite, TxBudget, TxOp, WritePolicy, WriteStep};

impl Mvcc {
    pub(crate) async fn current_revision(&self) -> Result<i64, Error> {
        let rv = self
            .cluster
            .db
            .read(TxOp::WatchHead, TxBudget::Op, self, |tx, mvcc| {
                Box::pin(async move {
                    let (rv, ()) = futures::try_join!(
                        async { tx.get_read_version().await.map_err(Error::from) },
                        mvcc.fence_read(tx),
                    )?;
                    Ok(rv)
                })
            })
            .await?;
        Ok(self.cluster.codec.max_revision(rv))
    }

    pub(crate) async fn watch_create_snapshot(&self) -> Result<(i64, i64), Error> {
        let (rv, compact) = self
            .cluster
            .db
            .read(TxOp::WatchHead, TxBudget::Op, self, |tx, mvcc| {
                Box::pin(async move {
                    let (rv, compact, ()) = futures::try_join!(
                        async { tx.get_read_version().await.map_err(Error::from) },
                        mvcc.refresh_compact_revision(tx, true),
                        mvcc.fence_read(tx),
                    )?;
                    Ok((rv, compact))
                })
            })
            .await?;
        Ok((self.cluster.codec.max_revision(rv), compact))
    }

    /// Commits a `ReplaySafe` write-conflict barrier over dirty `WriteBarrier` slots.
    ///
    /// Because every event write adds a read conflict on its hashed slot, once this barrier
    /// commits any earlier unknown-result write has either persisted at or before the returned
    /// revision or will abort on conflict. `slots == 0` or `u64::MAX` fences all 64 slots.
    pub(crate) async fn conflict_barrier_revision(&self, barrier_slots: u64) -> Result<i64, Error> {
        let res = self
            .cluster
            .db
            .write_stamped(
                TxOp::WatchBarrier,
                WritePolicy::ReplaySafe,
                TxBudget::Op,
                &(self, barrier_slots),
                |tx, &(mvcc, slots)| {
                    Box::pin(async move {
                        mvcc.fence_leader(tx).await?;
                        if slots == 0 || slots == u64::MAX {
                            let (begin, end) = mvcc.cluster.layout.write_barrier_range();
                            tx.add_write_conflict_range(&begin, &end)?;
                        } else {
                            let mut bits = slots;
                            while bits != 0 {
                                let slot = bits.trailing_zeros() as u8;
                                bits &= bits - 1;
                                tx.add_write_conflict(
                                    &mvcc.cluster.layout.pack_write_barrier_key(slot),
                                )?;
                            }
                        }
                        Ok(WriteStep::Commit(()))
                    })
                },
            )
            .await?;
        match res {
            StampedWrite::Committed { commit, .. } => {
                Ok(self.cluster.codec.max_revision(commit.commit_version()))
            }
            StampedWrite::Skipped(()) => {
                Err(Error::Internal("conflict barrier did not commit".into()))
            }
        }
    }
}
