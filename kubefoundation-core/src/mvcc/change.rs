use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

use super::Mvcc;
use super::value::read_version_value;
use crate::Error;
use crate::command::{
    ChangePage, Event, EventType, KV_OVERHEAD_BYTES, KeySpan, KeyValue, estimated_event_bytes,
    event_bytes,
};
use crate::fdb::{
    BATCH_OP_TIMEOUT, RangeOption, StampedWrite, StreamingMode, Tx, TxBudget, WritePolicy,
    WriteStep, timeout_opt,
};
use crate::layout::{ChangeRecord, OP_PUT};
use crate::metrics::{TxOp, record_watch_change_log_lookup};
use crate::rev::CommitVersion;
use crate::util::{continue_key, wait_flag};

const SCAN_TX_ROUNDS: usize = 16;
const MAX_MATCHED_CHANGES: usize = 256;
const MAX_SCAN_ROWS_PER_PAGE: usize = 16_384;
const WATCH_EVENT_CONCURRENCY: usize = 32;
const CHANGE_LOG_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_LOG_SEGMENTS: usize = 4096;
const SEG_OVERHEAD_BYTES: usize = 128;
const RAW_ROW_OVERHEAD_BYTES: usize = 56;

type RawChangeRow = (CommitVersion, u16, ChangeRecord);

#[derive(Clone)]
pub(crate) struct RevisionGroup {
    revision: i64,
    changes: Vec<(CommitVersion, ChangeRecord)>,
}

impl RevisionGroup {
    fn estimated_bytes(&self, need_prev_kv: bool) -> usize {
        self.changes.iter().fold(0usize, |acc, (_, change)| {
            let prev = need_prev_kv.then(|| change.prev_value_len()).flatten();
            acc.saturating_add(estimated_event_bytes(
                change.key.len(),
                change.value_len as usize,
                prev,
            ))
        })
    }
}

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

#[derive(Clone)]
struct LogSegment {
    end_rev: i64,
    bytes: usize,
    rows: Arc<[RawChangeRow]>,
}

struct InflightLoad {
    id: u64,
    start_rev: i64,
    target_rev: i64,
    rx: watch::Receiver<bool>,
}

struct ChangeLogInner {
    segments: BTreeMap<i64, LogSegment>,
    total_bytes: usize,
    next_flight_id: u64,
    inflight: Vec<InflightLoad>,
}

pub(super) struct ChangeLogCache {
    inner: Mutex<ChangeLogInner>,
}

struct FlightGuard<'a> {
    cache: &'a ChangeLogCache,
    id: u64,
    start_rev: i64,
    target_rev: i64,
    done_tx: watch::Sender<bool>,
}

impl FlightGuard<'_> {
    fn covers(&self, rev: i64) -> bool {
        self.start_rev <= rev && rev <= self.target_rev
    }
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        {
            let mut inner = self.cache.inner.lock().expect("change log cache poisoned");
            inner.inflight.retain(|entry| entry.id != self.id);
        }
        let _ = self.done_tx.send_replace(true);
    }
}

struct FlightSlot<'a>(Mutex<Option<FlightGuard<'a>>>);

impl<'a> FlightSlot<'a> {
    fn new(guard: Option<FlightGuard<'a>>) -> Self {
        Self(Mutex::new(guard))
    }

    fn granted_end_for(&self, rev: i64) -> Option<i64> {
        self.0
            .lock()
            .expect("flight slot poisoned")
            .as_ref()
            .and_then(|guard| guard.covers(rev).then_some(guard.target_rev))
    }

    fn replace(&self, next: Option<FlightGuard<'a>>) {
        let prev = {
            let mut slot = self.0.lock().expect("flight slot poisoned");
            std::mem::replace(&mut *slot, next)
        };
        drop(prev);
    }

    fn finish(&self) {
        self.replace(None);
    }
}

enum StepAccess<'a> {
    Segment(LogSegment),
    Wait(watch::Receiver<bool>),
    Leader(FlightGuard<'a>),
}

enum PageAttempt {
    Ready(ChangePage, ChangeCursor),
    WaitFlight(watch::Receiver<bool>),
}

enum ScanOutcome {
    Ready(i64, Vec<RevisionGroup>),
    WaitFlight(watch::Receiver<bool>),
}

impl ChangeLogInner {
    fn evict_compacted(&mut self, compact_rev: i64) {
        while let Some((_, seg)) = self.segments.first_key_value() {
            if seg.end_rev >= compact_rev {
                break;
            }
            let (_, removed) = self.segments.pop_first().expect("first segment exists");
            self.total_bytes -= removed.bytes;
        }
    }

    fn find_covering(&mut self, start_rev: i64, compact_rev: i64) -> Option<LogSegment> {
        self.evict_compacted(compact_rev);
        let (_, seg) = self.segments.range(..=start_rev).next_back()?;
        (start_rev <= seg.end_rev).then(|| seg.clone())
    }
}

impl ChangeLogCache {
    pub(super) fn new() -> Self {
        Self {
            inner: Mutex::new(ChangeLogInner {
                segments: BTreeMap::new(),
                total_bytes: 0,
                next_flight_id: 1,
                inflight: Vec::new(),
            }),
        }
    }

    pub(super) fn evict_compacted(&self, compact_rev: i64) {
        let mut inner = self.inner.lock().expect("change log cache poisoned");
        inner.evict_compacted(compact_rev);
    }

    pub(super) fn total_bytes(&self) -> usize {
        self.inner
            .lock()
            .expect("change log cache poisoned")
            .total_bytes
    }

    fn resolve_step(&self, start_rev: i64, target_rev: i64, compact_rev: i64) -> StepAccess<'_> {
        let mut inner = self.inner.lock().expect("change log cache poisoned");
        if let Some(seg) = inner.find_covering(start_rev, compact_rev) {
            return StepAccess::Segment(seg);
        }
        if let Some(load) = inner
            .inflight
            .iter()
            .find(|load| load.start_rev <= start_rev && start_rev <= load.target_rev)
        {
            return StepAccess::Wait(load.rx.clone());
        }
        let mut grant_end = target_rev;
        if let Some((&next_seg_start, _)) = inner
            .segments
            .range((
                std::ops::Bound::Excluded(start_rev),
                std::ops::Bound::Included(target_rev),
            ))
            .next()
        {
            grant_end = grant_end.min(next_seg_start - 1);
        }
        for load in &inner.inflight {
            if load.start_rev > start_rev && load.start_rev <= grant_end {
                grant_end = load.start_rev - 1;
            }
        }
        let id = inner.next_flight_id;
        inner.next_flight_id += 1;
        let (done_tx, rx) = watch::channel(false);
        inner.inflight.push(InflightLoad {
            id,
            start_rev,
            target_rev: grant_end,
            rx,
        });
        StepAccess::Leader(FlightGuard {
            cache: self,
            id,
            start_rev,
            target_rev: grant_end,
            done_tx,
        })
    }

    fn find_covering(&self, start_rev: i64, compact_rev: i64) -> Option<LogSegment> {
        let mut inner = self.inner.lock().expect("change log cache poisoned");
        inner.find_covering(start_rev, compact_rev)
    }

    fn insert(&self, start_rev: i64, end_rev: i64, rows: Arc<[RawChangeRow]>, compact_rev: i64) {
        if start_rev > end_rev || end_rev < compact_rev {
            return;
        }
        let bytes = rows
            .iter()
            .map(|(_, _, r)| r.key.len().saturating_add(RAW_ROW_OVERHEAD_BYTES))
            .fold(SEG_OVERHEAD_BYTES, usize::saturating_add);
        if bytes > CHANGE_LOG_CACHE_BYTES {
            return;
        }
        let mut inner = self.inner.lock().expect("change log cache poisoned");
        inner.evict_compacted(compact_rev);
        if let Some((_, prev)) = inner.segments.range(..=start_rev).next_back()
            && prev.end_rev >= end_rev
        {
            return;
        }
        let dominated: Vec<i64> = inner
            .segments
            .range(start_rev..)
            .take_while(|(_, cur)| cur.end_rev <= end_rev)
            .map(|(&s, _)| s)
            .collect();
        for s in dominated {
            if let Some(old) = inner.segments.remove(&s) {
                inner.total_bytes -= old.bytes;
            }
        }
        inner.total_bytes += bytes;
        if let Some(prev) = inner.segments.insert(
            start_rev,
            LogSegment {
                end_rev,
                bytes,
                rows,
            },
        ) {
            inner.total_bytes -= prev.bytes;
        }
        while inner.segments.len() > MAX_LOG_SEGMENTS || inner.total_bytes > CHANGE_LOG_CACHE_BYTES
        {
            let (_, old) = inner.segments.pop_first().expect("nonempty segments");
            inner.total_bytes -= old.bytes;
        }
    }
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
        if self.fence.is_lost() {
            return Err(Error::LeadershipLost);
        }
        cursor.advance_to(req.start);
        let deadline = Instant::now() + BATCH_OP_TIMEOUT;

        loop {
            if self.fence.is_lost() {
                return Err(Error::LeadershipLost);
            }
            let mut flight = None;
            if !cursor.can_serve(req.start) && req.start <= req.target {
                loop {
                    if self.fence.is_lost() {
                        return Err(Error::LeadershipLost);
                    }
                    let cached_compact = self.cached_compact_revision();
                    if req.start < cached_compact {
                        break;
                    }
                    match self
                        .change_log
                        .resolve_step(req.start, req.target, cached_compact)
                    {
                        StepAccess::Segment(_) => break,
                        StepAccess::Leader(guard) => {
                            flight = Some(guard);
                            break;
                        }
                        StepAccess::Wait(mut rx) => {
                            record_watch_change_log_lookup("wait");
                            timeout_at(deadline, wait_flag(&mut rx))
                                .await
                                .map_err(|_| Error::Timeout)?;
                        }
                    }
                }
            }

            let flight_slot = FlightSlot::new(flight);
            let attempt = self
                .cluster
                .db
                .read(
                    req.op,
                    TxBudget::Deadline(deadline),
                    &(self, &req, &*cursor, &flight_slot),
                    |tx, &(mvcc, req, cached, flight_slot)| {
                        Box::pin(async move {
                            let res = mvcc
                                .read_watch_page_budgeted(tx, req, cached, flight_slot)
                                .await;
                            if res.is_err() {
                                flight_slot.finish();
                            }
                            res
                        })
                    },
                )
                .await?;
            drop(flight_slot);
            match attempt {
                PageAttempt::Ready(page, next_cursor) => {
                    *cursor = next_cursor;
                    return Ok(page);
                }
                PageAttempt::WaitFlight(mut rx) => {
                    timeout_at(deadline, wait_flag(&mut rx))
                        .await
                        .map_err(|_| Error::Timeout)?;
                }
            }
        }
    }

    async fn read_watch_page_budgeted<'a>(
        &'a self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
        cached: &ChangeCursor,
        flight_slot: &FlightSlot<'a>,
    ) -> Result<PageAttempt, Error> {
        if self.fence.is_lost() {
            flight_slot.finish();
            return Err(Error::LeadershipLost);
        }
        let soft_deadline = Instant::now() + super::SCAN_WINDOW;
        let ((), rv, compact) = futures::try_join!(
            self.fence_read(tx),
            async { tx.get_read_version().await.map_err(Error::from) },
            self.refresh_compact_revision(tx, true),
        )?;
        if req.start < compact {
            flight_slot.finish();
            return Ok(PageAttempt::Ready(
                ChangePage {
                    events: Vec::new(),
                    revision: compact - 1,
                    compact_revision: compact,
                    compacted: true,
                },
                ChangeCursor::default(),
            ));
        }

        let current = self.cluster.codec.max_revision(rv);
        let target = req.target.min(current);
        if req.start > target {
            flight_slot.finish();
            let mut cur = cached.clone();
            cur.advance_to(req.start);
            return Ok(PageAttempt::Ready(
                ChangePage {
                    events: Vec::new(),
                    revision: target,
                    compact_revision: compact,
                    compacted: false,
                },
                cur,
            ));
        }

        let mut cur = cached.clone();
        cur.advance_to(req.start);
        if !cur.can_serve(req.start) {
            let outcome = self
                .scan_change_groups(tx, req, target, compact, soft_deadline, flight_slot)
                .await?;
            flight_slot.finish();
            let (covered_rev, groups) = match outcome {
                ScanOutcome::Ready(covered_rev, groups) => (covered_rev, groups),
                ScanOutcome::WaitFlight(rx) => return Ok(PageAttempt::WaitFlight(rx)),
            };
            cur = ChangeCursor {
                start_floor: req.start,
                covered_rev,
                groups: Arc::from(groups),
                next_group: 0,
            };
        } else {
            flight_slot.finish();
        }

        let (revision, events) = self
            .consume_cursor_groups(tx, req, target, &mut cur, soft_deadline)
            .await?;
        cur.normalize();
        Ok(PageAttempt::Ready(
            ChangePage {
                events,
                revision,
                compact_revision: compact,
                compacted: false,
            },
            cur,
        ))
    }

    async fn scan_change_groups<'a>(
        &'a self,
        tx: &Tx,
        req: &ChangePageRequest<'_>,
        target: i64,
        compact: i64,
        soft_deadline: Instant,
        flight_slot: &FlightSlot<'a>,
    ) -> Result<ScanOutcome, Error> {
        let batch_limit = self.config.scan_batch.max(1);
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
            enum RoundPlan {
                Cached(LogSegment),
                Fetch(i64),
            }

            let plan = if let Some(seg) = self.change_log.find_covering(next_start, compact) {
                RoundPlan::Cached(seg)
            } else if let Some(grant_end) = flight_slot.granted_end_for(next_start) {
                RoundPlan::Fetch(grant_end)
            } else {
                flight_slot.finish();
                match self.change_log.resolve_step(next_start, target, compact) {
                    StepAccess::Segment(seg) => RoundPlan::Cached(seg),
                    StepAccess::Leader(guard) => {
                        let grant_end = guard.target_rev;
                        flight_slot.replace(Some(guard));
                        RoundPlan::Fetch(grant_end)
                    }
                    StepAccess::Wait(rx) => {
                        record_watch_change_log_lookup("wait");
                        if covered_rev >= req.start {
                            break;
                        }
                        return Ok(ScanOutcome::WaitFlight(rx));
                    }
                }
            };

            let (rows, range) = match plan {
                RoundPlan::Cached(seg) => {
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
                RoundPlan::Fetch(grant_end) => {
                    record_watch_change_log_lookup("miss");
                    let step_target = target.min(grant_end);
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
                    self.change_log
                        .insert(next_start, frontier, Arc::clone(&rows_arc), compact);
                    covered_rev = frontier;
                    if frontier >= grant_end {
                        flight_slot.finish();
                    }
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
                let revision = self.cluster.codec.to_revision(commit);
                if req.filter.is_none_or(|f| f.matches(&change.key)) {
                    change_bytes += change.key.len() + KV_OVERHEAD_BYTES;
                    matched_count += 1;
                    if let Some(last) = groups.last_mut()
                        && last.revision == revision
                    {
                        last.changes.push((commit, change.clone()));
                    } else {
                        groups.push(RevisionGroup {
                            revision,
                            changes: vec![(commit, change.clone())],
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
        Ok(ScanOutcome::Ready(target.min(covered_rev), groups))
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
                        ..RangeOption::from((cursor.as_ref(), commit_end.as_slice()))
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
        refs: &[(CommitVersion, &ChangeRecord)],
        need_prev_kv: bool,
        window_deadline: Option<Instant>,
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
            let mut flat_refs: Vec<(CommitVersion, &ChangeRecord)> = Vec::new();
            for group in &cur.groups[win_start..win_end] {
                for (commit, change) in &group.changes {
                    flat_refs.push((*commit, change));
                }
            }

            let mut hydrated = Vec::with_capacity(flat_refs.len());
            for chunk in flat_refs.chunks(WATCH_EVENT_CONCURRENCY) {
                let Some(chunk_events) = self
                    .hydrate_event_window(tx, chunk, req.need_prev_kv, window_deadline)
                    .await?
                else {
                    return Ok((
                        last_completed_rev.expect("soft deadline requires completed group"),
                        events,
                    ));
                };
                hydrated.extend(chunk_events);
            }

            for event in &hydrated {
                bytes = bytes.saturating_add(event_bytes(event));
            }
            events.extend(hydrated);
            let rev = cur.groups[win_end - 1].revision;
            last_completed_rev = Some(rev);
            cur.next_group = win_end;
            cur.start_floor = rev + 1;
        }

        cur.start_floor = covered + 1;
        Ok((covered, events))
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
                if let Some(kv) = self.cache.lookup_version_kv(&change.key, commit, revision) {
                    Ok(kv)
                } else {
                    read_version_value(
                        tx,
                        &self.cluster.layout,
                        self.cluster.codec,
                        &change.key,
                        commit,
                    )
                    .await
                }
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
                let prev_rev = self.cluster.codec.to_revision(change.prev_commit);
                if let Some(kv) =
                    self.cache
                        .lookup_version_kv(&change.key, change.prev_commit, prev_rev)
                {
                    Ok(Some(kv))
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

#[cfg(test)]
#[path = "../../tests/unit/watch_change.rs"]
mod tests;
