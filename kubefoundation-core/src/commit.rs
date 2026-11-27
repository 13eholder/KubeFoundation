use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

#[cfg(test)]
use crate::command::{BATCH_OVERHEAD_BYTES, event_bytes};
use crate::command::{Event, PrevValueRef};

#[derive(Debug, Clone)]
pub(crate) struct PendingEvent {
    pub(crate) event: Event,
    pub(crate) prev: Option<PrevValueRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirtyReason {
    UnknownCommit,
    Stall,
    BufferOffload,
    HydrateFailed,
}

impl DirtyReason {
    pub(crate) const ALL: [Self; 4] = [
        Self::UnknownCommit,
        Self::Stall,
        Self::BufferOffload,
        Self::HydrateFailed,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::UnknownCommit => "unknown_commit",
            Self::Stall => "stall",
            Self::BufferOffload => "buffer_offload",
            Self::HydrateFailed => "hydrate_failed",
        }
    }
}

#[derive(Debug)]
pub(crate) struct CommitBatch {
    pub(crate) revision: i64,
    pub(crate) committed_at: Instant,
    pub(crate) bytes: usize,
    pub(crate) events: Vec<PendingEvent>,
}

impl CommitBatch {
    pub(crate) fn new(
        revision: i64,
        committed_at: Instant,
        bytes: usize,
        events: Vec<PendingEvent>,
    ) -> Self {
        Self {
            revision,
            committed_at,
            bytes,
            events,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        revision: i64,
        committed_at: Instant,
        prev_bytes: usize,
        events: Vec<PendingEvent>,
    ) -> Self {
        let bytes = events
            .iter()
            .map(|pending| event_bytes(&pending.event))
            .sum::<usize>()
            .saturating_add(BATCH_OVERHEAD_BYTES)
            .saturating_add(prev_bytes);
        Self::new(revision, committed_at, bytes, events)
    }
}

struct InflightSlot {
    min_rev: i64,
    stall_at: Instant,
}

struct Inner {
    ordered_head: i64,
    barrier_floor: i64,
    next_id: u64,
    inflight: BTreeMap<u64, InflightSlot>,
    buffered: BTreeMap<i64, CommitBatch>,
    buffered_bytes: usize,
    in_publish: Option<(usize, Instant)>,
    max_buffered_bytes: usize,
    pending_dirty: Option<DirtyReason>,
}

impl Inner {
    fn new(initial_head: i64, max_buffered_bytes: usize) -> Self {
        Self {
            ordered_head: initial_head,
            barrier_floor: initial_head + 1,
            next_id: 1,
            inflight: BTreeMap::new(),
            buffered: BTreeMap::new(),
            buffered_bytes: 0,
            in_publish: None,
            max_buffered_bytes,
            pending_dirty: None,
        }
    }

    fn inflight_min(&self) -> Option<i64> {
        self.inflight.values().map(|slot| slot.min_rev).min()
    }

    fn in_publish_bytes(&self) -> usize {
        self.in_publish.map_or(0, |(bytes, _)| bytes)
    }

    fn total_bytes(&self) -> usize {
        self.buffered_bytes + self.in_publish_bytes()
    }

    fn mark_dirty(&mut self, reason: DirtyReason) {
        if !matches!(self.pending_dirty, Some(DirtyReason::UnknownCommit)) {
            self.pending_dirty = Some(reason);
        }
    }

    fn safe_rev(&self) -> i64 {
        self.inflight_min().map_or(i64::MAX, |rev| rev - 1)
    }

    fn advance_head(&mut self, rev: i64, dropped: &mut Vec<CommitBatch>) {
        self.ordered_head = self.ordered_head.max(rev);
        while let Some((&entry_rev, _)) = self.buffered.first_key_value() {
            if entry_rev > self.ordered_head {
                break;
            }
            let (_, removed) = self.buffered.pop_first().expect("buffered entry missing");
            self.buffered_bytes -= removed.bytes;
            dropped.push(removed);
        }
    }

    fn complete_batch(
        &mut self,
        id: u64,
        revision: i64,
        batch: CommitBatch,
    ) -> (Option<CommitBatch>, BTreeMap<i64, CommitBatch>) {
        self.inflight.remove(&id);
        if revision <= self.ordered_head {
            return (Some(batch), BTreeMap::new());
        }
        self.buffered_bytes += batch.bytes;
        let replaced = self.buffered.insert(revision, batch);
        if let Some(prev) = &replaced {
            self.buffered_bytes -= prev.bytes;
        }
        let offloaded = if self.total_bytes() > self.max_buffered_bytes {
            self.buffered_bytes = 0;
            self.mark_dirty(DirtyReason::BufferOffload);
            std::mem::take(&mut self.buffered)
        } else {
            BTreeMap::new()
        };
        (replaced, offloaded)
    }

    fn drain_ready(&mut self, page_bytes: usize) -> Vec<CommitBatch> {
        let safe = self.safe_rev();
        let drain_limit = page_bytes.min(self.max_buffered_bytes);
        let mut drained = Vec::new();
        let mut drained_bytes = 0usize;
        while let Some((&rev, batch)) = self.buffered.first_key_value() {
            if rev > safe {
                break;
            }
            if !drained.is_empty() && drained_bytes + batch.bytes > drain_limit {
                break;
            }
            let (_, batch) = self.buffered.pop_first().expect("buffered entry missing");
            self.buffered_bytes -= batch.bytes;
            drained_bytes += batch.bytes;
            drained.push(batch);
            if drained_bytes >= drain_limit {
                break;
            }
        }
        if !drained.is_empty() {
            let drained_oldest = drained
                .iter()
                .map(|batch| batch.committed_at)
                .min()
                .expect("non-empty drained batches");
            debug_assert!(self.in_publish.is_none());
            self.in_publish = Some((drained_bytes, drained_oldest));
        }
        drained
    }

    fn poll_action(
        &mut self,
        page_bytes: usize,
        progress_target: i64,
        batch_window: Duration,
        stall_delay: Duration,
        now: Instant,
    ) -> CommitAction {
        if let Some(reason) = self.pending_dirty.take() {
            return CommitAction::Recover {
                reason,
                from_head: self.ordered_head,
            };
        }

        let safe = self.safe_rev();
        let first_buffered = self.buffered.keys().next().copied();
        let has_ready = first_buffered.is_some_and(|rev| rev <= safe);

        if has_ready {
            if !batch_window.is_zero() && progress_target <= self.ordered_head {
                let first_at = self
                    .buffered
                    .values()
                    .next()
                    .expect("ready batch exists")
                    .committed_at;
                let deadline = first_at + batch_window;
                if now < deadline {
                    let drain_limit = page_bytes.min(self.max_buffered_bytes);
                    if self.buffered_bytes < drain_limit {
                        return CommitAction::WaitUntil(deadline);
                    }
                    let mut ready_bytes = 0usize;
                    for (&rev, batch) in &self.buffered {
                        if rev > safe {
                            break;
                        }
                        ready_bytes += batch.bytes;
                        if ready_bytes >= drain_limit {
                            break;
                        }
                    }
                    if ready_bytes < drain_limit {
                        return CommitAction::WaitUntil(deadline);
                    }
                }
            }

            let batches = self.drain_ready(page_bytes);
            debug_assert!(!batches.is_empty());
            return CommitAction::Publish { batches };
        }

        let inflight_min = self.inflight_min();
        if progress_target > self.ordered_head
            && inflight_min.is_none_or(|rev| rev > progress_target)
            && first_buffered.is_none_or(|rev| rev > progress_target)
        {
            return CommitAction::AdvanceProgress {
                target: progress_target,
            };
        }

        let blocked_rev = match (first_buffered, progress_target > self.ordered_head) {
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
            if now.saturating_duration_since(earliest_stall) >= stall_delay {
                return CommitAction::Recover {
                    reason: DirtyReason::Stall,
                    from_head: self.ordered_head,
                };
            }
            return CommitAction::WaitUntil(earliest_stall + stall_delay);
        }

        CommitAction::Wait
    }

    fn finish_recovery(
        &mut self,
        swept_to: i64,
        barrier_target: i64,
        now: Instant,
        dropped: &mut Vec<CommitBatch>,
    ) {
        debug_assert!(swept_to >= barrier_target);
        self.advance_head(swept_to, dropped);
        let next_floor = barrier_target + 1;
        self.barrier_floor = self.barrier_floor.max(next_floor);
        for slot in self.inflight.values_mut() {
            if slot.min_rev <= barrier_target {
                slot.min_rev = next_floor;
                slot.stall_at = now;
            }
        }
    }
}

pub(crate) enum CommitAction {
    Publish { batches: Vec<CommitBatch> },
    Recover { reason: DirtyReason, from_head: i64 },
    AdvanceProgress { target: i64 },
    WaitUntil(Instant),
    Wait,
}

pub(crate) struct CommitTracker {
    inner: Mutex<Inner>,
    local_committed_max: AtomicI64,
    prev_kv_watchers: AtomicUsize,
    notify: Notify,
}

impl CommitTracker {
    pub(crate) fn new(initial_head: i64, max_buffered_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(Inner::new(initial_head, max_buffered_bytes)),
            local_committed_max: AtomicI64::new(initial_head),
            prev_kv_watchers: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    pub(crate) fn adjust_prev_kv_watchers(&self, delta: isize) {
        if delta > 0 {
            self.prev_kv_watchers
                .fetch_add(delta as usize, Ordering::Release);
        } else if delta < 0 {
            self.prev_kv_watchers
                .fetch_sub(delta.unsigned_abs(), Ordering::Release);
        }
    }

    pub(crate) fn needs_prev_kv(&self) -> bool {
        self.prev_kv_watchers.load(Ordering::Acquire) > 0
    }

    #[cfg(all(test, feature = "fdb-tests"))]
    pub(crate) fn prev_kv_watchers(&self) -> usize {
        self.prev_kv_watchers.load(Ordering::Acquire)
    }

    pub(crate) fn notify(&self) -> &Notify {
        &self.notify
    }

    pub(crate) fn observe_committed(&self, rev: i64) {
        self.local_committed_max.fetch_max(rev, Ordering::Release);
    }

    pub(crate) fn register_inflight(self: &Arc<Self>, raw_min_rev: i64) -> CommitGuard {
        let local_min = self.local_committed_max.load(Ordering::Acquire) + 1;
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        let id = inner.next_id;
        inner.next_id += 1;
        let min_rev = raw_min_rev.max(local_min).max(inner.barrier_floor);
        inner.inflight.insert(
            id,
            InflightSlot {
                min_rev,
                stall_at: Instant::now(),
            },
        );
        CommitGuard {
            tracker: Arc::clone(self),
            id,
            active: true,
        }
    }

    fn complete_batch(&self, id: u64, revision: i64, batch: CommitBatch) {
        self.observe_committed(revision);
        let (stale, offloaded) = {
            let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
            inner.complete_batch(id, revision, batch)
        };
        drop(stale);
        drop(offloaded);
        self.notify.notify_one();
    }

    fn release_inflight(&self, id: u64) {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        inner.inflight.remove(&id);
        drop(inner);
        self.notify.notify_one();
    }

    fn mark_unknown_inflight(&self, id: u64) {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        inner.inflight.remove(&id);
        inner.mark_dirty(DirtyReason::UnknownCommit);
        drop(inner);
        self.notify.notify_one();
    }

    pub(crate) fn poll_action(
        &self,
        page_bytes: usize,
        progress_target: i64,
        batch_window: Duration,
        stall_delay: Duration,
    ) -> CommitAction {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        inner.poll_action(
            page_bytes,
            progress_target,
            batch_window,
            stall_delay,
            Instant::now(),
        )
    }

    pub(crate) fn finish_drain(&self, head_rev: i64) {
        let mut dropped = Vec::new();
        {
            let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
            inner.in_publish = None;
            inner.advance_head(head_rev, &mut dropped);
        }
        drop(dropped);
        self.notify.notify_one();
    }

    pub(crate) fn abort_drain(&self, reason: DirtyReason) {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        inner.in_publish = None;
        inner.mark_dirty(reason);
        drop(inner);
        self.notify.notify_one();
    }

    pub(crate) fn advance_head(&self, rev: i64, notify: bool) {
        let mut dropped = Vec::new();
        {
            let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
            inner.advance_head(rev, &mut dropped);
        }
        drop(dropped);
        if notify {
            self.notify.notify_one();
        }
    }

    pub(crate) fn finish_recovery(&self, swept_to: i64, barrier_target: i64) {
        let mut dropped = Vec::new();
        {
            let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
            inner.finish_recovery(swept_to, barrier_target, Instant::now(), &mut dropped);
        }
        drop(dropped);
        self.notify.notify_one();
    }

    pub(crate) fn metrics_snapshot(&self) -> (usize, Duration) {
        self.metrics_snapshot_at(Instant::now())
    }

    fn metrics_snapshot_at(&self, now: Instant) -> (usize, Duration) {
        let inner = self.inner.lock().expect("commit tracker lock poisoned");
        let bytes = inner.total_bytes();
        let in_publish_oldest = inner.in_publish.map(|(_, at)| at);
        let buffered_oldest = inner
            .buffered
            .values()
            .next()
            .map(|batch| batch.committed_at);
        let oldest = match (in_publish_oldest, buffered_oldest) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        drop(inner);
        let lag = oldest.map_or(Duration::ZERO, |at| now.saturating_duration_since(at));
        (bytes, lag)
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl CommitTracker {
    pub(crate) fn latest_buffered_rev(&self) -> Option<i64> {
        self.inner
            .lock()
            .expect("commit tracker lock poisoned")
            .buffered
            .keys()
            .next_back()
            .copied()
    }

    pub(crate) fn dirty_reason(&self) -> Option<DirtyReason> {
        self.inner
            .lock()
            .expect("commit tracker lock poisoned")
            .pending_dirty
    }

    pub(crate) fn has_inflight(&self) -> bool {
        !self
            .inner
            .lock()
            .expect("commit tracker lock poisoned")
            .inflight
            .is_empty()
    }
}

pub(crate) struct CommitGuard {
    tracker: Arc<CommitTracker>,
    id: u64,
    active: bool,
}

impl CommitGuard {
    pub(crate) fn release(mut self) {
        if self.active {
            self.active = false;
            self.tracker.release_inflight(self.id);
        }
    }

    pub(crate) fn complete(mut self, revision: i64, batch: CommitBatch) {
        if self.active {
            self.active = false;
            self.tracker.complete_batch(self.id, revision, batch);
        }
    }
}

impl Drop for CommitGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.tracker.mark_unknown_inflight(self.id);
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/commit_status.rs"]
mod tests;
