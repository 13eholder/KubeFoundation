// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt;
use futures::stream::FuturesOrdered;
use tokio::time::Instant;

use super::Mvcc;
use super::change_log::{LogAccess, RawChangeRow, Waiter};
use super::value::{kv_from_meta, read_version};
use crate::Error;
use crate::command::{
    ChangePage, Event, EventType, KV_OVERHEAD_BYTES, KeySpan, KeyValue, estimated_event_bytes,
    event_bytes,
};
use crate::fdb::{BATCH_OP_TIMEOUT, RangeOption, StreamingMode, Tx, TxBudget, TxOp, timeout_opt};
use crate::layout::{ChangeRecord, OP_PUT};
use crate::metrics::record_watch_change_log_lookup;
use crate::rev::CommitVersion;
use crate::util::continue_key;

const SCAN_TX_ROUNDS: usize = 16;
const MAX_MATCHED_CHANGES: usize = 256;
const MAX_SCAN_ROWS_PER_PAGE: usize = 16_384;
const WATCH_EVENT_CONCURRENCY: usize = 32;

struct RevisionGroup {
    revision: i64,
    commit: CommitVersion,
    changes: Vec<ChangeRecord>,
}

impl RevisionGroup {
    fn estimated_bytes(&self, need_prev_kv: bool) -> usize {
        self.changes.iter().fold(0usize, |acc, change| {
            let prev = need_prev_kv.then(|| change.prev_value_len()).flatten();
            acc.saturating_add(estimated_event_bytes(
                change.key.len(),
                change.value_len as usize,
                prev,
            ))
        })
    }
}

fn append_event(
    events: &mut Vec<Event>,
    mut event: Event,
    reuse: Option<(usize, u32)>,
) -> Result<(), Error> {
    if let Some((index, prev_len)) = reuse {
        let prev = &events[index].kv;
        if prev.value.len() != prev_len as usize {
            return Err(Error::data_loss(
                "mismatched previous value length",
                &prev.key,
            ));
        }
        event.prev_kv = Some(prev.clone());
    }
    events.push(event);
    Ok(())
}

// Selects complete revision groups fitting within `page_bytes` and `WATCH_EVENT_CONCURRENCY`,
// always taking at least the first group so a single revision is never split across pages.
fn select_hydration_window(
    groups: &[RevisionGroup],
    need_prev_kv: bool,
    current_page_bytes: usize,
    page_bytes: usize,
    single_group_only: bool,
) -> usize {
    let Some(first) = groups.first() else {
        return 0;
    };
    let first_bytes = first.estimated_bytes(need_prev_kv);
    if current_page_bytes > 0 && current_page_bytes.saturating_add(first_bytes) > page_bytes {
        return 0;
    }
    let mut count = 1usize;
    let mut events = first.changes.len();
    let mut total_bytes = current_page_bytes.saturating_add(first_bytes);
    if single_group_only || total_bytes >= page_bytes {
        return count;
    }
    while count < groups.len() {
        let next = &groups[count];
        let next_len = next.changes.len();
        let next_bytes = next.estimated_bytes(need_prev_kv);
        if events.saturating_add(next_len) > WATCH_EVENT_CONCURRENCY
            || total_bytes.saturating_add(next_bytes) > page_bytes
        {
            break;
        }
        events = events.saturating_add(next_len);
        total_bytes = total_bytes.saturating_add(next_bytes);
        count += 1;
        if total_bytes >= page_bytes {
            break;
        }
    }
    count
}

/// Reusable cursor caching already-scanned `SUB_CHANGE` revision groups across Watch replay pages.
#[derive(Clone, Default)]
pub(crate) struct ChangeCursor {
    start_floor: i64,
    covered_rev: i64,
    groups: Arc<[RevisionGroup]>,
    next_group: usize,
}

impl ChangeCursor {
    fn can_serve(&self, start: i64) -> bool {
        self.start_floor > 0 && start >= self.start_floor && start <= self.covered_rev
    }

    fn advance_to(&mut self, start: i64) {
        if !self.can_serve(start) {
            *self = Self::default();
            return;
        }
        while self.next_group < self.groups.len() && self.groups[self.next_group].revision < start {
            self.next_group += 1;
        }
        self.start_floor = start;
    }

    fn normalize(&mut self) {
        if self.next_group >= self.groups.len() {
            self.groups = Arc::default();
            self.next_group = 0;
        }
        if self.start_floor > self.covered_rev && self.groups.is_empty() {
            *self = Self::default();
        }
    }
}

enum Attempt<T> {
    Ready(T),
    Wait(Waiter),
}

struct ChangePageRequest<'a> {
    op: TxOp,
    start: i64,
    target: i64,
    filter: Option<&'a KeySpan>,
    need_prev_kv: bool,
    page_bytes: usize,
    max_rounds: usize,
}

impl Mvcc {
    pub(crate) async fn change_page(
        &self,
        start: i64,
        target: i64,
        page_bytes: usize,
        cursor: &mut ChangeCursor,
    ) -> Result<ChangePage, Error> {
        self.read_change_page(
            ChangePageRequest {
                op: TxOp::WatchRecover,
                start,
                target,
                filter: None,
                need_prev_kv: true,
                page_bytes,
                max_rounds: 1,
            },
            cursor,
        )
        .await
    }

    pub(crate) async fn sync_change_page(
        &self,
        start: i64,
        target: i64,
        filter: &KeySpan,
        need_prev_kv: bool,
        page_bytes: usize,
        cursor: &mut ChangeCursor,
    ) -> Result<ChangePage, Error> {
        self.read_change_page(
            ChangePageRequest {
                op: TxOp::WatchSync,
                start,
                target,
                filter: Some(filter),
                need_prev_kv,
                page_bytes,
                max_rounds: SCAN_TX_ROUNDS,
            },
            cursor,
        )
        .await
    }

    async fn read_change_page(
        &self,
        req: ChangePageRequest<'_>,
        cursor: &mut ChangeCursor,
    ) -> Result<ChangePage, Error> {
        let deadline = Instant::now() + BATCH_OP_TIMEOUT;
        loop {
            if self.fence.is_lost() {
                return Err(Error::LeadershipLost);
            }
            let mut initial = if !cursor.can_serve(req.start)
                && req.start <= req.target
                && req.start >= self.cached_compact_revision()
            {
                match self.change_log.acquire(req.start, req.target) {
                    LogAccess::Wait(waiter) => {
                        waiter.wait(deadline).await?;
                        continue;
                    }
                    access => Some(access),
                }
            } else {
                None
            };
            let attempt = self
                .cluster
                .db
                .read(
                    req.op,
                    TxBudget::Deadline(deadline),
                    &(self, &req, &*cursor),
                    |tx, &(mvcc, req, cached)| {
                        Box::pin(mvcc.read_watch_page_budgeted(tx, req, cached, initial.take()))
                    },
                )
                .await?;
            match attempt {
                Attempt::Ready((page, next)) => {
                    *cursor = next;
                    return Ok(page);
                }
                Attempt::Wait(waiter) => waiter.wait(deadline).await?,
            }
        }
    }

    async fn read_watch_page_budgeted(
        &self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
        cached: &ChangeCursor,
        initial: Option<LogAccess>,
    ) -> Result<Attempt<(ChangePage, ChangeCursor)>, Error> {
        let soft_deadline = Instant::now() + super::SCAN_WINDOW;
        let ((), rv, compact) = futures::try_join!(
            self.fence_read(tx),
            async { tx.get_read_version().await.map_err(Error::from) },
            self.refresh_compact_revision(tx, true),
        )?;
        if req.start < compact {
            return Ok(Attempt::Ready((
                ChangePage {
                    events: Vec::new(),
                    revision: compact - 1,
                    compact_revision: compact,
                    compacted: true,
                },
                ChangeCursor::default(),
            )));
        }
        let target = req.target.min(self.cluster.codec.max_revision(rv));
        let mut cur = cached.clone();
        cur.advance_to(req.start);
        if req.start > target {
            return Ok(Attempt::Ready((
                ChangePage {
                    events: Vec::new(),
                    revision: target,
                    compact_revision: compact,
                    compacted: false,
                },
                cur,
            )));
        }
        if !cur.can_serve(req.start) {
            cur = match self
                .scan_change_groups(tx, req, target, soft_deadline, initial)
                .await?
            {
                Attempt::Ready(cursor) => cursor,
                Attempt::Wait(waiter) => return Ok(Attempt::Wait(waiter)),
            };
        }

        let (revision, events) = self
            .consume_cursor_groups(tx, req, target, &mut cur, soft_deadline)
            .await?;
        cur.normalize();
        Ok(Attempt::Ready((
            ChangePage {
                events,
                revision,
                compact_revision: compact,
                compacted: false,
            },
            cur,
        )))
    }

    async fn scan_change_groups(
        &self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
        target: i64,
        soft_deadline: Instant,
        mut access: Option<LogAccess>,
    ) -> Result<Attempt<ChangeCursor>, Error> {
        let batch_limit = self.config.scan_batch;
        let max_change_bytes = req.page_bytes.saturating_mul(4).max(4 * 1024 * 1024);
        let mut groups: Vec<RevisionGroup> = Vec::new();
        let mut matched_count = 0usize;
        let mut change_bytes = 0usize;
        let mut scanned_rows = 0usize;
        let mut covered_rev = req.start - 1;
        let mut prev_key_order: Option<(CommitVersion, u16)> = None;

        for round in 0..req.max_rounds.max(1) {
            let next_start = covered_rev + 1;
            if next_start > target {
                break;
            }
            if round > 0
                && (Instant::now() >= soft_deadline || scanned_rows >= MAX_SCAN_ROWS_PER_PAGE)
            {
                break;
            }
            let plan = access
                .take()
                .unwrap_or_else(|| self.change_log.acquire(next_start, target));
            let (rows, range) = match plan {
                LogAccess::Wait(_) if round > 0 => break,
                LogAccess::Wait(waiter) => return Ok(Attempt::Wait(waiter)),
                LogAccess::Cached(seg) => {
                    record_watch_change_log_lookup("hit");
                    let seg_frontier = seg.end_rev.min(target);
                    let start_commit = self.cluster.codec.to_commit(next_start);
                    let start_idx = seg.rows.partition_point(|(c, _, _)| *c < start_commit);
                    let end_idx = if seg.end_rev <= target {
                        seg.rows.len()
                    } else {
                        let end_commit = self.cluster.codec.to_commit(target);
                        seg.rows.partition_point(|(c, _, _)| *c <= end_commit)
                    };
                    covered_rev = seg_frontier;
                    (seg.rows, start_idx..end_idx)
                }
                LogAccess::Load(guard) => {
                    record_watch_change_log_lookup("miss");
                    let step_target = target.min(guard.end());
                    let step_limit =
                        batch_limit.min(MAX_SCAN_ROWS_PER_PAGE.saturating_sub(scanned_rows).max(1));
                    let round_deadline = (round > 0).then_some(soft_deadline);
                    let Some(step) = timeout_opt(
                        round_deadline,
                        self.read_change_step(tx, next_start, step_target, step_limit),
                    )
                    .await
                    else {
                        break;
                    };
                    let (rows, frontier) = step?;
                    let rows_arc: Arc<[RawChangeRow]> = Arc::from(rows);
                    let len = rows_arc.len();
                    access = guard
                        .publish(frontier, Arc::clone(&rows_arc))
                        .map(LogAccess::Load);
                    covered_rev = frontier;
                    (rows_arc, 0..len)
                }
            };
            for &(commit, seq, ref change) in &rows[range] {
                if let Some(prev) = prev_key_order
                    && (commit, seq) <= prev
                {
                    return Err(Error::data_loss("out-of-order change key", &change.key));
                }
                prev_key_order = Some((commit, seq));
                scanned_rows += 1;
                if req.filter.is_none_or(|f| f.matches(&change.key)) {
                    change_bytes += change.key.len() + KV_OVERHEAD_BYTES;
                    matched_count += 1;
                    if let Some(last) = groups.last_mut()
                        && last.commit == commit
                    {
                        last.changes.push(change.clone());
                    } else {
                        groups.push(RevisionGroup {
                            revision: self.cluster.codec.to_revision(commit),
                            commit,
                            changes: vec![change.clone()],
                        });
                    }
                }
            }
            if covered_rev >= target
                || matched_count >= MAX_MATCHED_CHANGES
                || change_bytes >= max_change_bytes
                || scanned_rows >= MAX_SCAN_ROWS_PER_PAGE
            {
                break;
            }
        }
        Ok(Attempt::Ready(ChangeCursor {
            start_floor: req.start,
            covered_rev,
            groups: groups.into(),
            next_group: 0,
        }))
    }

    async fn read_change_step(
        &self,
        tx: &Tx,
        start: i64,
        target: i64,
        batch_limit: usize,
    ) -> Result<(Vec<RawChangeRow>, i64), Error> {
        let (begin, end) = self.cluster.layout.change_commit_range(
            self.cluster.codec.to_commit(start),
            self.cluster.codec.to_commit(target),
        );
        let mut batch = tx
            .get_range(
                &RangeOption {
                    limit: Some(batch_limit),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await?;
        let mut rows = Vec::with_capacity(batch.len());
        for row in batch.iter() {
            let (commit, seq) = self.cluster.layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value(), row.key())?;
            rows.push((commit, seq, change));
        }
        if !batch.more() {
            return Ok((rows, target));
        }
        let Some(&(first_commit, _, _)) = rows.first() else {
            return Err(Error::data_loss("empty change batch with more", &begin));
        };
        let &(last_commit, _, _) = rows.last().expect("nonempty change rows");
        let last_rev = self.cluster.codec.to_revision(last_commit);
        if first_commit != last_commit {
            while rows
                .last()
                .is_some_and(|(commit, _, _)| *commit == last_commit)
            {
                rows.pop();
            }
            return Ok((rows, last_rev - 1));
        }
        let commit_end = self.cluster.layout.change_commit_end(last_commit);
        let cont_limit = self.config.scan_batch.max(1);
        let mut cursor = continue_key(batch.last().expect("nonempty change batch").key());
        while batch.more() {
            batch = tx
                .get_range(
                    &RangeOption {
                        limit: Some(cont_limit),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((cursor.as_slice(), commit_end.as_slice()))
                    },
                    1,
                    true,
                )
                .await?;
            if batch.is_empty() && batch.more() {
                return Err(Error::data_loss("empty change batch with more", &cursor));
            }
            for row in batch.iter() {
                let (commit, seq) = self.cluster.layout.unpack_change_key(row.key())?;
                let change = ChangeRecord::decode(row.value(), row.key())?;
                rows.push((commit, seq, change));
            }
            if batch.more() {
                cursor = continue_key(batch.last().expect("nonempty change batch").key());
            }
        }
        Ok((rows, last_rev))
    }

    async fn hydrate_event_window(
        &self,
        tx: &Tx,
        groups: &[RevisionGroup],
        need_prev_kv: bool,
        events: &mut Vec<Event>,
    ) -> Result<(), Error> {
        let mut latest = HashMap::new();
        let mut pending = FuturesOrdered::new();
        for group in groups {
            for change in &group.changes {
                let reuse = if need_prev_kv && groups.len() > 1 {
                    let prior = if change.op == OP_PUT {
                        let index = events.len() + pending.len();
                        latest.insert(&change.key, (group.commit, index))
                    } else {
                        latest.remove(&change.key)
                    };
                    prior
                        .filter(|(commit, _)| *commit == change.prev_commit)
                        .map(|(_, index)| (index, change.prev_value_len))
                } else {
                    None
                };
                pending.push_back(async move {
                    let event = self
                        .read_watch_event(tx, group, change, need_prev_kv && reuse.is_none())
                        .await?;
                    Ok::<_, Error>((event, reuse))
                });
                if pending.len() == WATCH_EVENT_CONCURRENCY {
                    let (event, reuse) = pending.try_next().await?.expect("full hydration window");
                    append_event(events, event, reuse)?;
                }
            }
        }
        while let Some((event, reuse)) = pending.try_next().await? {
            append_event(events, event, reuse)?;
        }
        Ok(())
    }

    async fn consume_cursor_groups(
        &self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
        target: i64,
        cur: &mut ChangeCursor,
        soft_deadline: Instant,
    ) -> Result<(i64, Vec<Event>), Error> {
        let covered = cur.covered_rev.min(target);
        let group_end = cur.next_group
            + cur.groups[cur.next_group..].partition_point(|g| g.revision <= covered);

        let page_bytes = req.page_bytes;
        let mut events = Vec::new();
        let mut bytes = 0usize;
        let mut last_completed_rev = None;

        while cur.next_group < group_end {
            if let Some(rev) = last_completed_rev
                && (bytes >= page_bytes || Instant::now() >= soft_deadline)
            {
                return Ok((rev, events));
            }
            let window_deadline = last_completed_rev.map(|_| soft_deadline);
            let single_group_only = last_completed_rev.is_none() && Instant::now() >= soft_deadline;
            let win_start = cur.next_group;
            let win_count = select_hydration_window(
                &cur.groups[win_start..group_end],
                req.need_prev_kv,
                bytes,
                page_bytes,
                single_group_only,
            );
            if win_count == 0 {
                return Ok((
                    last_completed_rev.expect("page byte cap requires completed group"),
                    events,
                ));
            }
            let win_end = win_start + win_count;
            let checkpoint = events.len();
            let hydrate = self.hydrate_event_window(
                tx,
                &cur.groups[win_start..win_end],
                req.need_prev_kv,
                &mut events,
            );
            let Some(result) = timeout_opt(window_deadline, hydrate).await else {
                events.truncate(checkpoint);
                return Ok((
                    last_completed_rev.expect("soft deadline requires completed group"),
                    events,
                ));
            };
            result?;
            for event in &events[checkpoint..] {
                bytes = bytes.saturating_add(event_bytes(event));
            }
            let rev = cur.groups[win_end - 1].revision;
            last_completed_rev = Some(rev);
            cur.next_group = win_end;
            cur.start_floor = rev + 1;
        }

        cur.start_floor = covered + 1;
        Ok((covered, events))
    }

    async fn read_watch_kv(
        &self,
        tx: &Tx,
        key: &Bytes,
        commit: CommitVersion,
        revision: i64,
        raw_len: u32,
    ) -> Result<KeyValue, Error> {
        if let Some(kv) = self.cache.lookup_version_kv(key, commit, revision) {
            if kv.value.len() != raw_len as usize {
                return Err(Error::data_loss("mismatched cached value length", key));
            }
            return Ok(kv);
        }
        let (header, value) =
            read_version(tx, &self.cluster.layout, key, commit, raw_len as usize).await?;
        let meta = header
            .view(commit, revision)
            .expect("version read rejects tombstones");
        Ok(kv_from_meta(key, &meta, value))
    }

    async fn read_watch_event(
        &self,
        tx: &Tx,
        group: &RevisionGroup,
        change: &ChangeRecord,
        need_prev_kv: bool,
    ) -> Result<Event, Error> {
        let current = async {
            if change.op == OP_PUT {
                self.read_watch_kv(
                    tx,
                    &change.key,
                    group.commit,
                    group.revision,
                    change.value_len,
                )
                .await
            } else {
                Ok(KeyValue {
                    key: change.key.clone(),
                    create_revision: 0,
                    mod_revision: group.revision,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                })
            }
        };
        let previous = async {
            if !need_prev_kv || change.prev_commit == CommitVersion::ZERO {
                return Ok(None);
            }
            let revision = self.cluster.codec.to_revision(change.prev_commit);
            self.read_watch_kv(
                tx,
                &change.key,
                change.prev_commit,
                revision,
                change.prev_value_len,
            )
            .await
            .map(Some)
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

#[cfg(test)]
#[path = "../../tests/unit/watch_change.rs"]
mod tests;
