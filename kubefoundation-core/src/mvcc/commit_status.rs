use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::command::{BATCH_OVERHEAD_BYTES, Event, event_bytes};
use crate::rev::CommitVersion;

#[derive(Debug, Clone)]
pub(crate) struct PendingEvent {
    pub(crate) event: Event,
    pub(crate) prev_commit: CommitVersion,
    pub(crate) prev_rev: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum DirtyKind {
    SweepOnly,
    NeedBarrier,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirtyReason {
    UnknownCommit,
    Stall,
    BufferOffload,
}

impl DirtyReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::UnknownCommit => "need_barrier",
            Self::Stall => "stall",
            Self::BufferOffload => "buffer_offload",
        }
    }
}

#[derive(Debug)]
pub(crate) struct CommitBatch {
    pub(crate) revision: i64,
    pub(crate) committed_at: Instant,
    pub(crate) buf_bytes: usize,
    pub(crate) page_bytes: usize,
    pub(crate) events: Vec<PendingEvent>,
}

impl CommitBatch {
    pub(crate) fn new(
        revision: i64,
        committed_at: Instant,
        prev_bytes: usize,
        events: Vec<PendingEvent>,
    ) -> Self {
        let buf_bytes = events
            .iter()
            .map(|pending| event_bytes(&pending.event))
            .sum::<usize>()
            .saturating_add(BATCH_OVERHEAD_BYTES);
        let page_bytes = buf_bytes.saturating_add(prev_bytes);
        Self {
            revision,
            committed_at,
            buf_bytes,
            page_bytes,
            events,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct DirtyState {
    kind: DirtyKind,
    from: i64,
    reason: DirtyReason,
}

struct InflightSlot {
    min_rev: i64,
    stall_at: Instant,
}

struct Inner {
    published_head: i64,
    barrier_floor: i64,
    next_id: u64,
    inflight: BTreeMap<u64, InflightSlot>,
    buffered: BTreeMap<i64, CommitBatch>,
    buffered_bytes: usize,
    draining_bytes: usize,
    draining_oldest_committed_at: Option<Instant>,
    max_buffered_bytes: usize,
    dirty: Option<DirtyState>,
    dirty_gen: u64,
}

impl Inner {
    fn new(initial_head: i64, max_buffered_bytes: usize) -> Self {
        Self {
            published_head: initial_head,
            barrier_floor: initial_head + 1,
            next_id: 1,
            inflight: BTreeMap::new(),
            buffered: BTreeMap::new(),
            buffered_bytes: 0,
            draining_bytes: 0,
            draining_oldest_committed_at: None,
            max_buffered_bytes,
            dirty: None,
            dirty_gen: 0,
        }
    }

    fn inflight_min(&self) -> Option<i64> {
        self.inflight.values().map(|slot| slot.min_rev).min()
    }

    fn mark_dirty(&mut self, from: i64, kind: DirtyKind, reason: DirtyReason) {
        let from = from.max(self.published_head + 1);
        self.dirty_gen += 1;
        match &mut self.dirty {
            Some(existing) => {
                existing.from = existing.from.min(from);
                if kind > existing.kind {
                    existing.kind = kind;
                    existing.reason = reason;
                }
            }
            None => {
                self.dirty = Some(DirtyState { kind, from, reason });
            }
        }
    }

    fn safe_rev(&self) -> i64 {
        let inflight_cap = self.inflight_min().map_or(i64::MAX, |rev| rev - 1);
        let dirty_cap = self.dirty.map_or(i64::MAX, |dirty| dirty.from - 1);
        inflight_cap.min(dirty_cap)
    }

    fn evict_excess(&mut self, dropped: &mut Discard) {
        let mut evicted_from: Option<i64> = None;
        while self.buffered_bytes + self.draining_bytes > self.max_buffered_bytes {
            let Some((tail_rev, removed)) = self.buffered.pop_last() else {
                break;
            };
            self.buffered_bytes -= removed.buf_bytes;
            dropped.push(removed);
            evicted_from = Some(evicted_from.map_or(tail_rev, |prev| prev.min(tail_rev)));
        }
        if let Some(from) = evicted_from {
            self.mark_dirty(from, DirtyKind::SweepOnly, DirtyReason::BufferOffload);
        }
    }

    fn complete_batch(
        &mut self,
        id: u64,
        revision: i64,
        batch: CommitBatch,
        dropped: &mut Discard,
    ) {
        self.inflight.remove(&id);
        if revision <= self.published_head {
            dropped.push(batch);
            return;
        }
        self.buffered_bytes += batch.buf_bytes;
        self.buffered.insert(revision, batch);
        self.evict_excess(dropped);
    }

    fn abort_inflight(&mut self, id: u64, min_rev: i64, in_commit: bool) {
        let slot = self.inflight.remove(&id);
        if in_commit {
            let from = slot.map_or(min_rev, |s| s.min_rev).max(min_rev);
            self.mark_dirty(from, DirtyKind::NeedBarrier, DirtyReason::UnknownCommit);
        }
    }

    fn drain_ready(
        &mut self,
        page_bytes: usize,
        dropped: &mut Discard,
    ) -> (Vec<CommitBatch>, usize) {
        let safe = self.safe_rev();
        let drain_limit = page_bytes.min(self.max_buffered_bytes);
        let mut drained = Vec::new();
        let mut drained_page_bytes = 0usize;
        while let Some((&rev, batch)) = self.buffered.first_key_value() {
            if rev > safe {
                break;
            }
            let next_page_bytes = batch.page_bytes;
            if drained.is_empty() && next_page_bytes > self.max_buffered_bytes {
                let (_, batch) = self.buffered.pop_first().expect("buffered entry missing");
                self.buffered_bytes -= batch.buf_bytes;
                dropped.push(batch);
                self.mark_dirty(rev, DirtyKind::SweepOnly, DirtyReason::BufferOffload);
                break;
            }
            if !drained.is_empty() && drained_page_bytes + next_page_bytes > drain_limit {
                break;
            }
            let (_, batch) = self.buffered.pop_first().expect("buffered entry missing");
            self.buffered_bytes -= batch.buf_bytes;
            self.draining_bytes += next_page_bytes;
            drained_page_bytes += next_page_bytes;
            drained.push(batch);
            if drained_page_bytes >= drain_limit {
                break;
            }
        }
        if !drained.is_empty() {
            let drained_oldest = drained.iter().map(|batch| batch.committed_at).min();
            self.draining_oldest_committed_at =
                match (self.draining_oldest_committed_at, drained_oldest) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
            self.evict_excess(dropped);
        }
        (drained, drained_page_bytes)
    }

    fn poll_action(
        &mut self,
        page_bytes: usize,
        progress_target: i64,
        barrier_delay: Duration,
        allow_partial_batch: bool,
        now: Instant,
        dropped: &mut Discard,
    ) -> PublisherAction {
        let safe = self.safe_rev();
        let first_buffered = self.buffered.keys().next().copied();
        let has_ready = first_buffered.is_some_and(|rev| rev <= safe);

        if has_ready && self.dirty.is_none() && !allow_partial_batch {
            let ready_bytes = self
                .buffered
                .iter()
                .take_while(|(rev, _)| **rev <= safe)
                .map(|(_, batch)| batch.page_bytes)
                .sum::<usize>();
            if ready_bytes < page_bytes && progress_target <= self.published_head {
                let first_at = self
                    .buffered
                    .values()
                    .next()
                    .expect("ready batch exists")
                    .committed_at;
                return PublisherAction::WaitBatch { first_at };
            }
        }

        if has_ready {
            let (batches, bytes) = self.drain_ready(page_bytes, dropped);
            if !batches.is_empty() {
                return PublisherAction::Publish { batches, bytes };
            }
        }

        if let Some(dirty) = self.dirty {
            return PublisherAction::Recover {
                snapshot_gen: self.dirty_gen,
                kind: dirty.kind,
                reason: dirty.reason,
                from_head: self.published_head,
            };
        }

        let inflight_min = self.inflight_min();
        if progress_target > self.published_head
            && inflight_min.is_none_or(|rev| rev > progress_target)
            && first_buffered.is_none_or(|rev| rev > progress_target)
        {
            self.published_head = progress_target;
            return PublisherAction::AdvanceProgress {
                target: progress_target,
            };
        }

        let blocked_rev = match (first_buffered, progress_target > self.published_head) {
            (Some(buf), true) => Some(buf.min(progress_target)),
            (Some(buf), false) => Some(buf),
            (None, true) => Some(progress_target),
            (None, false) => None,
        };
        if let Some(blocked) = blocked_rev
            && let Some(earliest_stall) = self
                .inflight
                .values()
                .filter(|slot| slot.min_rev <= blocked)
                .map(|slot| slot.stall_at)
                .min()
        {
            if now.saturating_duration_since(earliest_stall) >= barrier_delay {
                let from = inflight_min.expect("blocking inflight missing");
                self.mark_dirty(from, DirtyKind::SweepOnly, DirtyReason::Stall);
                let dirty = self.dirty.expect("stall dirty missing");
                return PublisherAction::Recover {
                    snapshot_gen: self.dirty_gen,
                    kind: dirty.kind,
                    reason: dirty.reason,
                    from_head: self.published_head,
                };
            }
            return PublisherAction::WaitUntil(earliest_stall + barrier_delay);
        }

        PublisherAction::Wait
    }

    fn finish_recovery(
        &mut self,
        snapshot_gen: u64,
        swept_to: i64,
        advance_floor: bool,
        now: Instant,
        dropped: &mut Discard,
    ) {
        self.published_head = self.published_head.max(swept_to);
        while let Some((&rev, _)) = self.buffered.first_key_value() {
            if rev > swept_to {
                break;
            }
            let (_, removed) = self.buffered.pop_first().expect("buffered entry missing");
            self.buffered_bytes -= removed.buf_bytes;
            dropped.push(removed);
        }
        for slot in self.inflight.values_mut() {
            if slot.min_rev <= swept_to {
                slot.min_rev = swept_to + 1;
                slot.stall_at = now;
            }
        }
        if advance_floor {
            self.barrier_floor = self.barrier_floor.max(swept_to + 1);
        }
        if self.dirty_gen == snapshot_gen {
            self.dirty = None;
        } else if let Some(dirty) = &mut self.dirty {
            dirty.from = dirty.from.max(swept_to + 1);
        }
    }
}

enum Discard {
    None,
    One(CommitBatch),
    Many(Vec<CommitBatch>),
}

impl Discard {
    fn push(&mut self, batch: CommitBatch) {
        match std::mem::replace(self, Self::None) {
            Self::None => *self = Self::One(batch),
            Self::One(first) => *self = Self::Many(vec![first, batch]),
            Self::Many(mut list) => {
                list.push(batch);
                *self = Self::Many(list);
            }
        }
    }
}

pub(crate) enum PublisherAction {
    Publish {
        batches: Vec<CommitBatch>,
        bytes: usize,
    },
    Recover {
        snapshot_gen: u64,
        kind: DirtyKind,
        reason: DirtyReason,
        from_head: i64,
    },
    AdvanceProgress {
        target: i64,
    },
    WaitBatch {
        first_at: Instant,
    },
    WaitUntil(Instant),
    Wait,
}

pub(crate) struct CommitStatus {
    inner: Mutex<Inner>,
    notify: Notify,
}

impl CommitStatus {
    pub(crate) fn new(initial_head: i64, max_buffered_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(Inner::new(initial_head, max_buffered_bytes)),
            notify: Notify::new(),
        }
    }

    pub(crate) fn notify(&self) -> &Notify {
        &self.notify
    }

    pub(crate) fn register_inflight(self: &Arc<Self>, raw_min_rev: i64) -> CommitGuard {
        let mut inner = self.inner.lock().expect("commit status lock poisoned");
        let id = inner.next_id;
        inner.next_id += 1;
        let min_rev = raw_min_rev.max(inner.barrier_floor);
        inner.inflight.insert(
            id,
            InflightSlot {
                min_rev,
                stall_at: Instant::now(),
            },
        );
        CommitGuard {
            status: Arc::clone(self),
            id,
            min_rev,
            in_commit: false,
            active: true,
        }
    }

    fn complete_batch(&self, id: u64, revision: i64, batch: CommitBatch) {
        let mut dropped = Discard::None;
        {
            let mut inner = self.inner.lock().expect("commit status lock poisoned");
            inner.complete_batch(id, revision, batch, &mut dropped);
        }
        drop(dropped);
        self.notify.notify_one();
    }

    fn abort_inflight(&self, id: u64, min_rev: i64, in_commit: bool) {
        let mut inner = self.inner.lock().expect("commit status lock poisoned");
        inner.abort_inflight(id, min_rev, in_commit);
        drop(inner);
        self.notify.notify_one();
    }

    pub(crate) fn poll_action(
        &self,
        page_bytes: usize,
        progress_target: i64,
        barrier_delay: Duration,
        allow_partial_batch: bool,
    ) -> PublisherAction {
        let mut dropped = Discard::None;
        let action = {
            let mut inner = self.inner.lock().expect("commit status lock poisoned");
            inner.poll_action(
                page_bytes,
                progress_target,
                barrier_delay,
                allow_partial_batch,
                Instant::now(),
                &mut dropped,
            )
        };
        drop(dropped);
        action
    }

    pub(crate) fn finish_drain(&self, head_rev: i64, bytes: usize) {
        let mut inner = self.inner.lock().expect("commit status lock poisoned");
        inner.draining_bytes -= bytes;
        if inner.draining_bytes == 0 {
            inner.draining_oldest_committed_at = None;
        }
        inner.published_head = inner.published_head.max(head_rev);
        drop(inner);
        self.notify.notify_one();
    }

    pub(crate) fn finish_recovery(&self, snapshot_gen: u64, swept_to: i64, advance_floor: bool) {
        let mut dropped = Discard::None;
        {
            let mut inner = self.inner.lock().expect("commit status lock poisoned");
            inner.finish_recovery(
                snapshot_gen,
                swept_to,
                advance_floor,
                Instant::now(),
                &mut dropped,
            );
        }
        drop(dropped);
        self.notify.notify_one();
    }

    pub(crate) fn metrics_snapshot(&self) -> (usize, Duration) {
        self.metrics_snapshot_at(Instant::now())
    }

    fn metrics_snapshot_at(&self, now: Instant) -> (usize, Duration) {
        let inner = self.inner.lock().expect("commit status lock poisoned");
        let bytes = inner.buffered_bytes + inner.draining_bytes;
        let buffered_oldest = inner
            .buffered
            .values()
            .next()
            .map(|batch| batch.committed_at);
        let oldest = match (inner.draining_oldest_committed_at, buffered_oldest) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        drop(inner);
        let lag = oldest.map_or(Duration::ZERO, |at| now.saturating_duration_since(at));
        (bytes, lag)
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl CommitStatus {
    pub(crate) fn latest_buffered_rev(&self) -> Option<i64> {
        self.inner
            .lock()
            .expect("commit status lock poisoned")
            .buffered
            .keys()
            .next_back()
            .copied()
    }

    pub(crate) fn dirty_kind(&self) -> Option<DirtyKind> {
        self.inner
            .lock()
            .expect("commit status lock poisoned")
            .dirty
            .map(|d| d.kind)
    }
}

pub(crate) struct CommitGuard {
    status: Arc<CommitStatus>,
    id: u64,
    min_rev: i64,
    in_commit: bool,
    active: bool,
}

impl CommitGuard {
    pub(crate) fn set_in_commit(&mut self, in_commit: bool) {
        self.in_commit = in_commit;
        if !in_commit && self.active {
            self.active = false;
            self.status.abort_inflight(self.id, self.min_rev, false);
        }
    }

    pub(crate) fn complete(mut self, revision: i64, batch: CommitBatch) {
        self.active = false;
        self.status.complete_batch(self.id, revision, batch);
    }
}

impl Drop for CommitGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.status
                .abort_inflight(self.id, self.min_rev, self.in_commit);
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commit_status.rs"]
mod tests;
