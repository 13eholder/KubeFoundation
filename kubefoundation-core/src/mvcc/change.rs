use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::time::Instant as TokioInstant;

use super::value::read_version_value;
use super::{Mvcc, SCAN_TX_DURATION, SCAN_TX_ROUNDS};
use crate::Error;
use crate::command::{
    ChangePage, ChangePageLimit, Event, EventType, KV_OVERHEAD_BYTES, KeySpan, KeyValue,
    PrevValueRef, event_bytes,
};
use crate::fdb::{
    RangeOption, StampedWrite, StreamingMode, Tx, TxBudget, WritePolicy, WriteStep, timeout_opt,
};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, Meta, OP_PUT, change_bucket};
use crate::metrics::TxOp;
use crate::rev::CommitVersion;
use crate::util::continue_key;

const WATCH_EVENT_CONCURRENCY: usize = 32;

#[derive(Clone, Copy)]
struct PageReadBudget {
    max_rounds: usize,
    soft_duration: Duration,
}

struct ChangePageRequest<'a> {
    op: TxOp,
    start: i64,
    target: i64,
    filter: Option<&'a KeySpan>,
    need_prev_kv: bool,
    limit: ChangePageLimit,
    budget: PageReadBudget,
}

struct RevisionGroup {
    revision: i64,
    changes: Vec<(CommitVersion, ChangeRecord)>,
}

impl Mvcc {
    pub(crate) async fn current_revision(&self) -> Result<i64, Error> {
        let rv = self
            .cluster
            .db
            .read(TxOp::WatchHead, TxBudget::Op, self, |tx, mvcc| {
                Box::pin(async move {
                    let (rv, ()) = futures::try_join!(
                        async { tx.get_read_version().await.map_err(Error::from) },
                        mvcc.fence_leader(tx),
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
                        mvcc.fence_leader(tx),
                    )?;
                    Ok((rv, compact))
                })
            })
            .await?;
        Ok((self.cluster.codec.max_revision(rv), compact))
    }

    pub(crate) async fn conflict_barrier_revision(&self) -> Result<i64, Error> {
        let epoch_key = self.cluster.layout.pack_meta_key(Meta::LeaderEpoch);
        let res = self
            .cluster
            .db
            .write_stamped(
                TxOp::WatchBarrier,
                WritePolicy::ReplaySafe,
                TxBudget::Op,
                &(self, epoch_key.as_slice()),
                |tx, &(mvcc, epoch_key)| {
                    Box::pin(async move {
                        mvcc.fence_leader(tx).await?;
                        tx.add_write_conflict(epoch_key)?;
                        Ok(WriteStep::Commit(()))
                    })
                },
            )
            .await?;
        match res {
            StampedWrite::Committed { commit, .. } => {
                Ok(self.cluster.codec.max_revision(commit.commit_version()))
            }
            StampedWrite::Done(()) => {
                Err(Error::Internal("conflict barrier did not commit".into()))
            }
        }
    }

    pub(crate) async fn resolve_watch_values(
        &self,
        missing: &[PrevValueRef],
    ) -> Result<(i64, Vec<Option<KeyValue>>), Error> {
        if missing.is_empty() {
            return Ok((self.cached_compact_revision(), Vec::new()));
        }
        self.cluster
            .db
            .read(
                TxOp::WatchHydrate,
                TxBudget::batch_op(),
                &(self, missing),
                |tx, &(mvcc, missing)| Box::pin(mvcc.read_missing_watch_values(tx, missing)),
            )
            .await
    }

    async fn read_missing_watch_values(
        &self,
        tx: &Tx,
        missing: &[PrevValueRef],
    ) -> Result<(i64, Vec<Option<KeyValue>>), Error> {
        let (compact_res, values) =
            futures::join!(self.refresh_compact_revision(tx, true), async {
                stream::iter(0..missing.len())
                    .map(|idx| {
                        let req = &missing[idx];
                        let commit = self.cluster.codec.versionstamp(req.value_revision);
                        read_version_value(
                            tx,
                            &self.cluster.layout,
                            self.cluster.codec,
                            &req.key,
                            commit,
                        )
                    })
                    .buffered(WATCH_EVENT_CONCURRENCY)
                    .collect::<Vec<_>>()
                    .await
            });
        let compact = compact_res?;
        let mut out = Vec::with_capacity(values.len());
        for (res, req) in values.into_iter().zip(missing.iter()) {
            match res {
                Ok(kv) => out.push(Some(kv)),
                Err(Error::DataLoss(_)) if req.required_at_revision < compact => out.push(None),
                Err(err) => return Err(err),
            }
        }
        Ok((compact, out))
    }

    pub(crate) async fn change_page(
        &self,
        start: i64,
        target: i64,
        filter: Option<&KeySpan>,
        need_prev_kv: bool,
        limit: ChangePageLimit,
    ) -> Result<ChangePage, Error> {
        self.read_change_page(ChangePageRequest {
            op: TxOp::WatchRecover,
            start,
            target,
            filter,
            need_prev_kv,
            limit,
            budget: PageReadBudget {
                max_rounds: 1,
                soft_duration: SCAN_TX_DURATION,
            },
        })
        .await
    }

    pub(crate) async fn sync_change_page(
        &self,
        start: i64,
        target: i64,
        filter: &KeySpan,
        need_prev_kv: bool,
        limit: ChangePageLimit,
    ) -> Result<ChangePage, Error> {
        self.read_change_page(ChangePageRequest {
            op: TxOp::WatchSync,
            start,
            target,
            filter: Some(filter),
            need_prev_kv,
            limit,
            budget: PageReadBudget {
                max_rounds: SCAN_TX_ROUNDS,
                soft_duration: SCAN_TX_DURATION,
            },
        })
        .await
    }

    async fn read_change_page(&self, req: ChangePageRequest<'_>) -> Result<ChangePage, Error> {
        self.cluster
            .db
            .read(
                req.op,
                TxBudget::batch_op(),
                &(self, &req),
                |tx, &(mvcc, req)| Box::pin(mvcc.read_watch_page_budgeted(tx, req)),
            )
            .await
    }

    async fn read_watch_page_budgeted(
        &self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
    ) -> Result<ChangePage, Error> {
        let cached_compact = self.cached_compact_revision();
        if req.start < cached_compact {
            return Ok(ChangePage {
                events: Vec::new(),
                revision: cached_compact - 1,
                compact_revision: cached_compact,
                has_prev_kv: req.need_prev_kv,
            });
        }
        let soft_deadline = TokioInstant::now() + req.budget.soft_duration;
        let (rv, compact) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.refresh_compact_revision(tx, true),
        )?;
        if req.start < compact {
            return Ok(ChangePage {
                events: Vec::new(),
                revision: compact - 1,
                compact_revision: compact,
                has_prev_kv: req.need_prev_kv,
            });
        }

        let current = self.cluster.codec.max_revision(rv);
        let target = req.target.min(current);
        if req.start > target {
            return Ok(ChangePage {
                events: Vec::new(),
                revision: target,
                compact_revision: compact,
                has_prev_kv: req.need_prev_kv,
            });
        }

        let (covered_rev, groups) = self
            .scan_complete_change_groups(tx, req, target, soft_deadline)
            .await?;
        let (revision, events) = self
            .hydrate_revision_groups(tx, req, covered_rev, &groups, soft_deadline)
            .await?;
        Ok(ChangePage {
            events,
            revision,
            compact_revision: compact,
            has_prev_kv: req.need_prev_kv,
        })
    }

    async fn scan_complete_change_groups(
        &self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
        target: i64,
        soft_deadline: TokioInstant,
    ) -> Result<(i64, Vec<RevisionGroup>), Error> {
        let point = req.filter.and_then(KeySpan::point_key).map(change_bucket);
        let buckets: Vec<i64> = point
            .map_or(0..CHANGE_BUCKETS as i64, |bucket| bucket..bucket + 1)
            .collect();
        let mut bucket_frontiers = vec![req.start - 1; buckets.len()];
        let mut changes = Vec::new();
        let mut change_bytes = 0usize;
        let max_change_bytes = req.limit.page_bytes.saturating_mul(4).max(4 * 1024 * 1024);

        for round in 0..req.budget.max_rounds.max(1) {
            if round > 0 && TokioInstant::now() >= soft_deadline {
                break;
            }
            let active: Vec<(usize, i64, i64)> = buckets
                .iter()
                .enumerate()
                .filter_map(|(idx, &bucket)| {
                    let next_start = bucket_frontiers[idx] + 1;
                    (next_start <= target).then_some((idx, bucket, next_start))
                })
                .collect();
            if active.is_empty() {
                break;
            }
            let round_deadline = (round > 0).then_some(soft_deadline);
            let scan_res = timeout_opt(round_deadline, async {
                stream::iter(active)
                    .map(|(idx, bucket, bucket_start)| async move {
                        let res = self
                            .read_bucket_page(
                                tx,
                                bucket,
                                bucket_start,
                                target,
                                req.limit.bucket_page,
                            )
                            .await?;
                        Ok::<_, Error>((idx, res))
                    })
                    .buffered(CHANGE_BUCKETS as usize)
                    .try_collect::<Vec<_>>()
                    .await
            })
            .await;
            let Some(scan_res) = scan_res else {
                break;
            };
            for (idx, (rows, frontier)) in scan_res? {
                bucket_frontiers[idx] = frontier;
                for (commit, seq, change) in rows {
                    if self.cluster.codec.to_revision(commit) > frontier {
                        continue;
                    }
                    if req.filter.is_none_or(|f| f.matches(&change.key)) {
                        change_bytes += change.key.len() + KV_OVERHEAD_BYTES;
                        changes.push((commit, seq, change));
                    }
                }
            }
            let completed_frontier = bucket_frontiers.iter().copied().min().unwrap_or(target);
            if completed_frontier >= target
                || change_bytes >= max_change_bytes
                || changes.iter().any(|(commit, _, _)| {
                    self.cluster.codec.to_revision(*commit) <= completed_frontier
                })
            {
                break;
            }
        }

        let completed_frontier = bucket_frontiers.iter().copied().min().unwrap_or(target);
        let covered_rev = target.min(completed_frontier);
        changes.sort_unstable_by_key(|(commit, seq, _)| (*commit, *seq));

        let mut groups: Vec<RevisionGroup> = Vec::new();
        for (commit, _, change) in changes {
            let revision = self.cluster.codec.to_revision(commit);
            if revision > covered_rev {
                break;
            }
            if let Some(last) = groups.last_mut()
                && last.revision == revision
            {
                last.changes.push((commit, change));
            } else {
                groups.push(RevisionGroup {
                    revision,
                    changes: vec![(commit, change)],
                });
            }
        }
        Ok((covered_rev, groups))
    }

    async fn hydrate_event_window(
        &self,
        tx: &Tx,
        refs: &[(CommitVersion, &ChangeRecord)],
        need_prev_kv: bool,
        window_deadline: Option<TokioInstant>,
    ) -> Result<Option<Vec<Event>>, Error> {
        let Some(res) = timeout_opt(window_deadline, async {
            stream::iter(0..refs.len())
                .map(|i| {
                    let (commit, change) = refs[i];
                    self.read_watch_event(tx, commit, change, need_prev_kv)
                })
                .buffered(WATCH_EVENT_CONCURRENCY)
                .try_collect::<Vec<_>>()
                .await
        })
        .await
        else {
            return Ok(None);
        };
        res.map(Some)
    }

    async fn hydrate_revision_groups(
        &self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
        covered_rev: i64,
        groups: &[RevisionGroup],
        soft_deadline: TokioInstant,
    ) -> Result<(i64, Vec<Event>), Error> {
        let need_prev_kv = req.need_prev_kv;
        let page_bytes = req.limit.page_bytes;
        let mut events = Vec::new();
        let mut bytes = 0usize;
        let mut last_completed_rev = None;
        let mut group_idx = 0usize;

        while group_idx < groups.len() {
            if let Some(rev) = last_completed_rev
                && TokioInstant::now() >= soft_deadline
            {
                return Ok((rev, events));
            }
            let window_deadline = last_completed_rev.map(|_| soft_deadline);
            let single_group_only =
                last_completed_rev.is_none() && TokioInstant::now() >= soft_deadline;
            let batch_start = group_idx;
            let mut flat_refs: Vec<(CommitVersion, &ChangeRecord)> = Vec::new();
            while group_idx < groups.len() {
                let len = groups[group_idx].changes.len();
                if !flat_refs.is_empty()
                    && (single_group_only || flat_refs.len() + len > WATCH_EVENT_CONCURRENCY)
                {
                    break;
                }
                for (commit, change) in &groups[group_idx].changes {
                    flat_refs.push((*commit, change));
                }
                group_idx += 1;
            }

            let mut hydrated = Vec::with_capacity(flat_refs.len());
            for chunk in flat_refs.chunks(WATCH_EVENT_CONCURRENCY) {
                let Some(chunk_events) = self
                    .hydrate_event_window(tx, chunk, need_prev_kv, window_deadline)
                    .await?
                else {
                    return Ok((
                        last_completed_rev.expect("soft deadline requires completed group"),
                        events,
                    ));
                };
                hydrated.extend(chunk_events);
            }

            let mut hydrated = hydrated.into_iter();
            for group in &groups[batch_start..group_idx] {
                for _ in 0..group.changes.len() {
                    let event = hydrated
                        .next()
                        .expect("hydrated count matches change count");
                    bytes += event_bytes(&event);
                    events.push(event);
                }
                last_completed_rev = Some(group.revision);
                if bytes >= page_bytes {
                    return Ok((group.revision, events));
                }
            }
        }

        Ok((covered_rev, events))
    }

    async fn read_bucket_page(
        &self,
        tx: &Tx,
        bucket: i64,
        start: i64,
        target: i64,
        bucket_page: usize,
    ) -> Result<(Vec<(CommitVersion, u16, ChangeRecord)>, i64), Error> {
        let (begin, end) = self.cluster.layout.change_bucket_range(
            bucket,
            self.cluster.codec.versionstamp(start),
            self.cluster.codec.versionstamp(target),
        );
        let mut batch = tx
            .get_range(
                &RangeOption {
                    limit: Some(bucket_page),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await?;
        let mut rows = Vec::with_capacity(batch.len());
        for row in batch.iter() {
            let (_, commit, seq) = self.cluster.layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value(), row.key())?;
            rows.push((commit, seq, change));
        }
        if !batch.more() {
            return Ok((rows, target));
        }
        let first_commit = rows.first().expect("nonempty change page with more").0;
        let last_commit = rows.last().expect("nonempty change page with more").0;
        let last_rev = self.cluster.codec.to_revision(last_commit);
        if first_commit != last_commit {
            return Ok((rows, last_rev - 1));
        }
        let commit_end = self
            .cluster
            .layout
            .change_bucket_commit_end(bucket, last_commit);
        let mut cursor = continue_key(batch.last().expect("nonempty change page with more").key());
        while batch.more() {
            batch = tx
                .get_range(
                    &RangeOption {
                        limit: Some(bucket_page),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((cursor.as_ref(), commit_end.as_slice()))
                    },
                    1,
                    true,
                )
                .await?;
            for row in batch.iter() {
                let (_, commit, seq) = self.cluster.layout.unpack_change_key(row.key())?;
                let change = ChangeRecord::decode(row.value(), row.key())?;
                rows.push((commit, seq, change));
            }
            if batch.more() {
                cursor = continue_key(batch.last().expect("nonempty change page with more").key());
            }
        }
        Ok((rows, last_rev))
    }

    async fn read_watch_event(
        &self,
        tx: &Tx,
        commit: CommitVersion,
        change: &ChangeRecord,
        need_prev_kv: bool,
    ) -> Result<Event, Error> {
        let revision = self.cluster.codec.to_revision(commit);
        let current = async {
            if change.op == OP_PUT {
                read_version_value(
                    tx,
                    &self.cluster.layout,
                    self.cluster.codec,
                    &change.key,
                    commit,
                )
                .await
            } else {
                Ok(KeyValue {
                    key: change.key.clone(),
                    create_revision: 0,
                    mod_revision: revision,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                })
            }
        };
        let previous = async {
            if !need_prev_kv || change.prev_commit == CommitVersion::ZERO || change.prev_tombstone {
                Ok(None)
            } else {
                read_version_value(
                    tx,
                    &self.cluster.layout,
                    self.cluster.codec,
                    &change.key,
                    change.prev_commit,
                )
                .await
                .map(Some)
            }
        };
        let (kv, prev_kv) = futures::try_join!(current, previous)?;
        Ok(Event {
            kind: if change.op == OP_PUT {
                EventType::Put
            } else {
                EventType::Delete
            },
            kv,
            prev_kv,
        })
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(crate) async fn read_missing_watch_values_for_test(
        &self,
        tx: &Tx,
        missing: &[PrevValueRef],
    ) -> Result<(i64, Vec<Option<KeyValue>>), Error> {
        self.read_missing_watch_values(tx, missing).await
    }

    pub(super) async fn change_page_with_budget_for_test(
        &self,
        range: (i64, i64),
        filter: Option<&KeySpan>,
        need_prev_kv: bool,
        limit: ChangePageLimit,
        budget: (usize, Duration),
    ) -> Result<ChangePage, Error> {
        self.read_change_page(ChangePageRequest {
            op: TxOp::WatchRecover,
            start: range.0,
            target: range.1,
            filter,
            need_prev_kv,
            limit,
            budget: PageReadBudget {
                max_rounds: budget.0,
                soft_duration: budget.1,
            },
        })
        .await
    }
}
