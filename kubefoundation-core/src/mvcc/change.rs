use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::time::Instant as TokioInstant;

use super::Mvcc;
use super::value::read_version_value;
use crate::Error;
use crate::command::{
    ChangePage, ChangePageLimit, Event, EventType, KV_OVERHEAD_BYTES, KeySpan, KeyValue,
    PrevValueRef, event_bytes,
};
use crate::fdb::{
    RangeOption, ReadOutcome, StepOutcome, StreamingMode, Tx, TxBudget, WritePolicy, WriteStep,
    run_at, timeout_opt,
};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, Meta, OP_PUT, change_bucket};
use crate::metrics::TxOp;
use crate::rev::CommitVersion;
use crate::util::continue_key;

const WATCH_EVENT_CONCURRENCY: usize = 32;
const MAX_SYNC_TX_ROUNDS: usize = 16;
const MAX_SYNC_TX_DURATION: Duration = Duration::from_millis(2000);

#[derive(Clone, Copy)]
struct PageReadBudget {
    max_rounds: usize,
    duration: Option<Duration>,
}

struct RevisionGroup {
    revision: i64,
    changes: Vec<(CommitVersion, ChangeRecord)>,
}

fn timeout_partial(
    start: i64,
    last_completed_rev: Option<i64>,
    pending_rev: i64,
    events: Vec<Event>,
) -> Result<(i64, Vec<Event>), Error> {
    if let Some(rev) = last_completed_rev {
        return Ok((rev, events));
    }
    if pending_rev > start {
        return Ok((pending_rev - 1, Vec::new()));
    }
    Err(Error::Timeout)
}

impl Mvcc {
    pub(crate) async fn current_revision(&self) -> Result<i64, Error> {
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::WatchHead, TxBudget::SinglePoint)?;
        loop {
            let res = run_at(reader.deadline(), async {
                Ok(self
                    .cluster
                    .codec
                    .max_revision(reader.tx().get_read_version().await?))
            })
            .await;
            if let ReadOutcome::Done(rev) = reader.step(res).await? {
                return Ok(rev);
            }
        }
    }

    pub(crate) async fn watch_create_snapshot(&self) -> Result<(i64, i64), Error> {
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::WatchHead, TxBudget::SinglePoint)?;
        loop {
            let res = run_at(reader.deadline(), async {
                let tx = reader.tx();
                let (rv, compact) = futures::try_join!(
                    async { tx.get_read_version().await.map_err(Error::from) },
                    self.refresh_compact_revision(tx, true),
                )?;
                Ok((self.cluster.codec.max_revision(rv), compact))
            })
            .await;
            if let ReadOutcome::Done(snapshot) = reader.step(res).await? {
                return Ok(snapshot);
            }
        }
    }

    pub(crate) async fn conflict_barrier_revision(&self) -> Result<i64, Error> {
        let mut writer = self
            .cluster
            .db
            .write_tx(TxOp::WatchBarrier, TxBudget::SinglePoint)?;
        loop {
            let res = {
                let tx = writer.tx();
                run_at(writer.deadline(), async {
                    self.fence_leader(tx).await?;
                    let epoch_key = self.cluster.layout.pack_meta_key(Meta::LeaderEpoch);
                    tx.add_write_conflict(&epoch_key)?;
                    Ok(WriteStep::Commit(()))
                })
                .await
            };
            match writer
                .step(WritePolicy::ReplaySafe, false, res, |_| {})
                .await?
            {
                StepOutcome::Retry => {}
                StepOutcome::Done(()) => unreachable!("conflict barrier always commits"),
                StepOutcome::Committed { evidence, .. } => {
                    let cv = evidence.committed_version();
                    if cv > 0 {
                        return Ok(self.cluster.codec.max_revision(cv));
                    }
                    return self.current_revision().await;
                }
                StepOutcome::CommitUnknown => {
                    writer.timeout();
                    return Err(Error::Timeout);
                }
            }
        }
    }

    pub(crate) async fn resolve_watch_values(
        &self,
        missing: &[PrevValueRef],
    ) -> Result<(i64, Vec<Option<KeyValue>>), Error> {
        if missing.is_empty() {
            let compact = self.compact_revision().await?;
            return Ok((compact, Vec::new()));
        }
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::WatchHydrate, TxBudget::Unbounded)?;
        loop {
            let res = run_at(
                reader.deadline(),
                self.read_missing_watch_values(reader.tx(), missing),
            )
            .await;
            if let ReadOutcome::Done(resolved) = reader.step(res).await? {
                return Ok(resolved);
            }
        }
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
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::WatchRecover, TxBudget::Unbounded)?;
        loop {
            let res = run_at(
                reader.deadline(),
                self.read_watch_page_budgeted(
                    reader.tx(),
                    start,
                    target,
                    filter,
                    need_prev_kv,
                    limit,
                    PageReadBudget {
                        max_rounds: 1,
                        duration: None,
                    },
                ),
            )
            .await;
            if let ReadOutcome::Done(page) = reader.step(res).await? {
                return Ok(page);
            }
        }
    }

    pub(crate) async fn sync_change_page(
        &self,
        start: i64,
        target: i64,
        filter: &KeySpan,
        need_prev_kv: bool,
        limit: ChangePageLimit,
    ) -> Result<ChangePage, Error> {
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::WatchSync, TxBudget::Unbounded)?;
        loop {
            let res = run_at(
                reader.deadline(),
                self.read_watch_page_budgeted(
                    reader.tx(),
                    start,
                    target,
                    Some(filter),
                    need_prev_kv,
                    limit,
                    PageReadBudget {
                        max_rounds: MAX_SYNC_TX_ROUNDS,
                        duration: Some(MAX_SYNC_TX_DURATION),
                    },
                ),
            )
            .await;
            if let ReadOutcome::Done(page) = reader.step(res).await? {
                return Ok(page);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_watch_page_budgeted(
        &self,
        tx: &Tx,
        start: i64,
        target: i64,
        filter: Option<&KeySpan>,
        need_prev_kv: bool,
        limit: ChangePageLimit,
        scan_budget: PageReadBudget,
    ) -> Result<ChangePage, Error> {
        let cached_compact = self.cached_compact_revision();
        if start < cached_compact {
            return Ok(ChangePage {
                events: Vec::new(),
                revision: cached_compact - 1,
                compact_revision: cached_compact,
                has_prev_kv: need_prev_kv,
            });
        }
        let deadline = scan_budget.duration.map(|dur| TokioInstant::now() + dur);
        let Some(init_res) = timeout_opt(deadline, async {
            futures::try_join!(
                async { tx.get_read_version().await.map_err(Error::from) },
                self.refresh_compact_revision(tx, true),
            )
        })
        .await
        else {
            return Err(Error::Timeout);
        };
        let (rv, compact) = init_res?;
        if start < compact {
            return Ok(ChangePage {
                events: Vec::new(),
                revision: compact - 1,
                compact_revision: compact,
                has_prev_kv: need_prev_kv,
            });
        }

        let current = self.cluster.codec.max_revision(rv);
        let target = target.min(current);
        if start > target {
            return Ok(ChangePage {
                events: Vec::new(),
                revision: target,
                compact_revision: compact,
                has_prev_kv: need_prev_kv,
            });
        }

        let (covered_rev, groups) = self
            .scan_complete_change_groups(tx, start, target, filter, limit, scan_budget, deadline)
            .await?;
        let (revision, events) = self
            .hydrate_revision_groups(
                tx,
                start,
                covered_rev,
                &groups,
                need_prev_kv,
                limit.page_bytes,
                deadline,
            )
            .await?;
        Ok(ChangePage {
            events,
            revision,
            compact_revision: compact,
            has_prev_kv: need_prev_kv,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn scan_complete_change_groups(
        &self,
        tx: &Tx,
        start: i64,
        target: i64,
        filter: Option<&KeySpan>,
        limit: ChangePageLimit,
        scan_budget: PageReadBudget,
        deadline: Option<TokioInstant>,
    ) -> Result<(i64, Vec<RevisionGroup>), Error> {
        let point = filter.and_then(KeySpan::point_key).map(change_bucket);
        let buckets: Vec<i64> = point
            .map_or(0..CHANGE_BUCKETS as i64, |bucket| bucket..bucket + 1)
            .collect();
        let mut bucket_frontiers = vec![start - 1; buckets.len()];
        let mut changes = Vec::new();
        let mut change_bytes = 0usize;
        let max_change_bytes = limit.page_bytes.saturating_mul(4).max(4 * 1024 * 1024);

        for round in 0..scan_budget.max_rounds.max(1) {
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
            let scan_res = timeout_opt(deadline, async {
                stream::iter(active)
                    .map(|(idx, bucket, bucket_start)| async move {
                        let res = self
                            .read_bucket_page(tx, bucket, bucket_start, target, limit.bucket_page)
                            .await?;
                        Ok::<_, Error>((idx, res))
                    })
                    .buffered(CHANGE_BUCKETS as usize)
                    .try_collect::<Vec<_>>()
                    .await
            })
            .await;
            let Some(scan_res) = scan_res else {
                if round == 0 {
                    return Err(Error::Timeout);
                }
                break;
            };
            for (idx, (rows, frontier)) in scan_res? {
                bucket_frontiers[idx] = frontier;
                for (commit, seq, change) in rows {
                    if self.cluster.codec.to_revision(commit) > frontier {
                        continue;
                    }
                    if filter.is_none_or(|f| f.matches(&change.key)) {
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

    #[allow(clippy::too_many_arguments)]
    async fn hydrate_revision_groups(
        &self,
        tx: &Tx,
        start: i64,
        covered_rev: i64,
        groups: &[RevisionGroup],
        need_prev_kv: bool,
        page_bytes: usize,
        deadline: Option<TokioInstant>,
    ) -> Result<(i64, Vec<Event>), Error> {
        let mut events = Vec::new();
        let mut bytes = 0usize;
        let mut last_completed_rev = None;
        let mut group_idx = 0usize;

        while group_idx < groups.len() {
            if groups[group_idx].changes.len() > WATCH_EVENT_CONCURRENCY {
                let group = &groups[group_idx];
                let mut group_events = Vec::with_capacity(group.changes.len());
                for chunk in group.changes.chunks(WATCH_EVENT_CONCURRENCY) {
                    let Some(chunk_res) = timeout_opt(deadline, async {
                        stream::iter(0..chunk.len())
                            .map(|i| {
                                let (commit, change) = &chunk[i];
                                self.read_watch_event(tx, *commit, change, need_prev_kv)
                            })
                            .buffered(WATCH_EVENT_CONCURRENCY)
                            .try_collect::<Vec<_>>()
                            .await
                    })
                    .await
                    else {
                        return timeout_partial(start, last_completed_rev, group.revision, events);
                    };
                    group_events.extend(chunk_res?);
                }
                for event in group_events {
                    bytes += event_bytes(&event);
                    events.push(event);
                }
                last_completed_rev = Some(group.revision);
                group_idx += 1;
                if bytes >= page_bytes {
                    return Ok((group.revision, events));
                }
                continue;
            }

            let batch_start = group_idx;
            let mut flat_refs: Vec<(CommitVersion, &ChangeRecord)> = Vec::new();
            while group_idx < groups.len() {
                let len = groups[group_idx].changes.len();
                if !flat_refs.is_empty() && flat_refs.len() + len > WATCH_EVENT_CONCURRENCY {
                    break;
                }
                for (commit, change) in &groups[group_idx].changes {
                    flat_refs.push((*commit, change));
                }
                group_idx += 1;
            }

            let Some(batch_res) = timeout_opt(deadline, async {
                stream::iter(0..flat_refs.len())
                    .map(|i| {
                        let (commit, change) = flat_refs[i];
                        self.read_watch_event(tx, commit, change, need_prev_kv)
                    })
                    .buffered(WATCH_EVENT_CONCURRENCY)
                    .try_collect::<Vec<_>>()
                    .await
            })
            .await
            else {
                return timeout_partial(
                    start,
                    last_completed_rev,
                    groups[batch_start].revision,
                    events,
                );
            };
            let mut hydrated = batch_res?.into_iter();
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
}
