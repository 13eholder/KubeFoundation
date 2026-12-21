// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Ordered commit bridge between concurrent MVCC writers and the serial Watch publisher.
//!
//! Writers register an inflight lower bound via [`CommitTracker::register_inflight`] before
//! committing; the publisher drains buffered batches strictly up to the minimum inflight lower
//! bound minus one, or recovers from `SUB_CHANGE` on stalls, buffer offload, or unknown commits.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::command::{BATCH_OVERHEAD_BYTES, Event, event_bytes};

/// Cause of a Watch recovery sweep from `SUB_CHANGE`.
///
/// `UnknownCommit` takes precedence over `Stall` and `BufferOffload` because it requires a
/// write-conflict barrier transaction rather than a read-only snapshot bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirtyReason {
    UnknownCommit,
    Stall,
    BufferOffload,
}

impl DirtyReason {
    pub(crate) const ALL: [Self; 3] = [Self::UnknownCommit, Self::Stall, Self::BufferOffload];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::UnknownCommit => "unknown_commit",
            Self::Stall => "stall",
            Self::BufferOffload => "buffer_offload",
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct EventBytes {
    pub(crate) payload: usize,
    page: usize,
}

impl EventBytes {
    pub(crate) fn record(&mut self, event: &Event) {
        self.payload += event.payload_bytes();
        self.page += event_bytes(event);
    }
}

#[derive(Debug)]
pub(crate) struct CommitBatch {
    pub(crate) revision: i64,
    pub(crate) committed_at: Instant,
    pub(crate) bytes: EventBytes,
    pub(crate) events: Vec<Event>,
}

impl CommitBatch {
    fn resident_bytes(&self) -> usize {
        BATCH_OVERHEAD_BYTES + self.events.capacity() * size_of::<Event>() + self.bytes.payload
    }
}

#[cfg(test)]
impl CommitBatch {
    pub(crate) fn for_test(revision: i64, committed_at: Instant, events: Vec<Event>) -> Self {
        let mut bytes = EventBytes::default();
        for event in &events {
            bytes.record(event);
        }
        Self {
            revision,
            committed_at,
            bytes,
            events,
        }
    }
}

struct InflightSlot {
    min_rev: i64,
    stall_at: Instant,
}

struct Inner {
    ordered_head: i64,
    local_committed_max: i64,
    barrier_floor: i64,
    progress_target: i64,
    next_id: u64,
    inflight: BTreeMap<u64, InflightSlot>,
    buffered: BTreeMap<i64, CommitBatch>,
    buffered_bytes: usize,
    in_publish: Option<(usize, Instant)>,
    max_buffered_bytes: usize,
    pending_dirty: Option<DirtyReason>,
    dirty_barrier_slots: u64,
}

impl Inner {
    fn new(initial_head: i64, max_buffered_bytes: usize) -> Self {
        Self {
            ordered_head: initial_head,
            local_committed_max: initial_head,
            barrier_floor: initial_head + 1,
            progress_target: initial_head,
            next_id: 1,
            inflight: BTreeMap::new(),
            buffered: BTreeMap::new(),
            buffered_bytes: 0,
            in_publish: None,
            max_buffered_bytes,
            pending_dirty: None,
            dirty_barrier_slots: 0,
        }
    }

    fn in_publish_bytes(&self) -> usize {
        self.in_publish.map_or(0, |(bytes, _)| bytes)
    }

    fn total_bytes(&self) -> usize {
        self.buffered_bytes + self.in_publish_bytes()
    }

    fn mark_dirty(&mut self, reason: DirtyReason) {
        // Never downgrade a pending `UnknownCommit` that requires a write-conflict barrier.
        if !matches!(self.pending_dirty, Some(DirtyReason::UnknownCommit)) {
            self.pending_dirty = Some(reason);
        }
    }

    // Highest revision guaranteed unreachable by any currently inflight write transaction.
    fn safe_rev(&self) -> i64 {
        self.inflight
            .values()
            .map(|slot| slot.min_rev - 1)
            .min()
            .unwrap_or(i64::MAX)
    }

    fn advance_head(&mut self, rev: i64, dropped: &mut Vec<CommitBatch>) {
        self.ordered_head = self.ordered_head.max(rev);
        while let Some((&entry_rev, _)) = self.buffered.first_key_value() {
            if entry_rev > self.ordered_head {
                break;
            }
            let (_, removed) = self.buffered.pop_first().expect("buffered entry missing");
            self.buffered_bytes -= removed.resident_bytes();
            dropped.push(removed);
        }
    }

    fn complete_batch(
        &mut self,
        id: u64,
        batch: CommitBatch,
    ) -> (Option<CommitBatch>, BTreeMap<i64, CommitBatch>) {
        let revision = batch.revision;
        self.local_committed_max = self.local_committed_max.max(revision);
        self.inflight.remove(&id);
        if revision <= self.ordered_head {
            return (Some(batch), BTreeMap::new());
        }
        self.buffered_bytes += batch.resident_bytes();
        let replaced = self.buffered.insert(revision, batch);
        if let Some(prev) = &replaced {
            self.buffered_bytes -= prev.resident_bytes();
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

    fn drain_ready(&mut self, page_bytes: usize, safe: i64) -> Vec<CommitBatch> {
        let drain_limit = page_bytes.min(self.max_buffered_bytes);
        let mut drained = Vec::new();
        let mut drained_bytes = 0usize;
        let mut page_size = 0usize;
        while let Some((&rev, batch)) = self.buffered.first_key_value() {
            if rev > safe {
                break;
            }
            let batch_size = batch.bytes.page + BATCH_OVERHEAD_BYTES;
            if !drained.is_empty() && page_size + batch_size > drain_limit {
                break;
            }
            let (_, batch) = self.buffered.pop_first().expect("buffered entry missing");
            let resident = batch.resident_bytes();
            self.buffered_bytes -= resident;
            drained_bytes += resident;
            page_size += batch_size;
            drained.push(batch);
            if page_size >= drain_limit {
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
        stall_delay: Duration,
        now: Instant,
    ) -> CommitAction {
        if let Some(reason) = self.pending_dirty.take() {
            let barrier_slots = std::mem::take(&mut self.dirty_barrier_slots);
            return CommitAction::Recover {
                reason,
                from_head: self.ordered_head,
                barrier_slots,
            };
        }

        let first = self.buffered.keys().next().copied();
        let progress = (self.progress_target > self.ordered_head).then_some(self.progress_target);
        let Some(target) = first.into_iter().chain(progress).min() else {
            return CommitAction::Wait;
        };

        let safe = self.safe_rev();
        if first.is_some_and(|rev| rev <= safe) {
            return CommitAction::Publish {
                batches: self.drain_ready(page_bytes, safe),
            };
        }
        if target <= safe {
            return CommitAction::AdvanceProgress { target };
        }

        let earliest = self
            .inflight
            .values()
            .filter(|slot| slot.min_rev <= target)
            .map(|slot| slot.stall_at)
            .min()
            .expect("unsafe target has an inflight blocker");
        if now.saturating_duration_since(earliest) >= stall_delay {
            return CommitAction::Recover {
                reason: DirtyReason::Stall,
                from_head: self.ordered_head,
                barrier_slots: 0,
            };
        }
        CommitAction::WaitUntil(earliest + stall_delay)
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
        // Raise `barrier_floor` and lift older inflight slots so already-swept revisions cannot re-stall publishing.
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
    Publish {
        batches: Vec<CommitBatch>,
    },
    Recover {
        reason: DirtyReason,
        from_head: i64,
        barrier_slots: u64,
    },
    AdvanceProgress {
        target: i64,
    },
    WaitUntil(Instant),
    Wait,
}

/// In-memory ordering bridge tracking inflight commits, ready batches, and recovery state.
///
/// # Concurrency
/// Uses a synchronous `std::sync::Mutex` for fast in-memory transitions; the lock is never held
/// across `.await` and evicted batches are dropped outside the critical section.
pub(crate) struct CommitTracker {
    inner: Mutex<Inner>,
    notify: Notify,
}

impl CommitTracker {
    pub(crate) fn new(initial_head: i64, max_buffered_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(Inner::new(initial_head, max_buffered_bytes)),
            notify: Notify::new(),
        }
    }

    pub(crate) fn notify(&self) -> &Notify {
        &self.notify
    }

    pub(crate) fn request_progress(&self, target: i64) {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        if target > inner.progress_target {
            inner.progress_target = target;
            if target > inner.ordered_head {
                drop(inner);
                self.notify.notify_one();
            }
        }
    }

    /// Registers an inflight event-producing commit before FDB `commit()`.
    ///
    /// Clamps the lower bound to `max(raw_min_rev, local_committed_max + 1, barrier_floor)`.
    pub(crate) fn register_inflight(
        self: &Arc<Self>,
        raw_min_rev: i64,
        barrier_slots: u64,
    ) -> CommitGuard {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        let id = inner.next_id;
        inner.next_id += 1;
        let min_rev = raw_min_rev
            .max(inner.local_committed_max + 1)
            .max(inner.barrier_floor);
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
            barrier_slots,
            active: true,
        }
    }

    fn complete_batch(&self, id: u64, batch: CommitBatch) {
        let (stale, offloaded) = {
            let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
            inner.complete_batch(id, batch)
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

    fn mark_unknown_inflight(&self, id: u64, barrier_slots: u64) {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        inner.inflight.remove(&id);
        inner.dirty_barrier_slots |= barrier_slots;
        inner.mark_dirty(DirtyReason::UnknownCommit);
        drop(inner);
        self.notify.notify_one();
    }

    pub(crate) fn poll_action(&self, page_bytes: usize, stall_delay: Duration) -> CommitAction {
        let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
        inner.poll_action(page_bytes, stall_delay, Instant::now())
    }

    pub(crate) fn advance_head(&self, head_rev: i64) {
        let mut dropped = Vec::new();
        {
            let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
            inner.in_publish = None;
            inner.advance_head(head_rev, &mut dropped);
        }
        drop(dropped);
    }

    pub(crate) fn finish_recovery(&self, swept_to: i64, barrier_target: i64) {
        let mut dropped = Vec::new();
        {
            let mut inner = self.inner.lock().expect("commit tracker lock poisoned");
            inner.finish_recovery(swept_to, barrier_target, Instant::now(), &mut dropped);
        }
        drop(dropped);
    }

    pub(crate) fn metrics_snapshot(&self) -> (usize, Duration) {
        self.metrics_snapshot_at(Instant::now())
    }

    fn metrics_snapshot_at(&self, now: Instant) -> (usize, Duration) {
        let inner = self.inner.lock().expect("commit tracker lock poisoned");
        let bytes = inner.total_bytes();
        let oldest = inner
            .buffered
            .values()
            .map(|batch| batch.committed_at)
            .chain(inner.in_publish.map(|(_, at)| at))
            .min();
        drop(inner);
        let lag = oldest.map_or(Duration::ZERO, |at| now.saturating_duration_since(at));
        (bytes, lag)
    }
}

/// RAII guard for an inflight event-producing commit registered in [`CommitTracker`].
///
/// Call [`CommitGuard::complete`] on commit success or [`CommitGuard::release`] when definitely
/// not committed. Dropping an active guard (for example on `commit_unknown_result` or task
/// cancellation) marks [`DirtyReason::UnknownCommit`] with its dirty `WriteBarrier` slots.
pub(crate) struct CommitGuard {
    tracker: Arc<CommitTracker>,
    id: u64,
    barrier_slots: u64,
    active: bool,
}

impl CommitGuard {
    pub(crate) fn release(mut self) {
        if self.active {
            self.active = false;
            self.tracker.release_inflight(self.id);
        }
    }

    pub(crate) fn complete(mut self, batch: CommitBatch) {
        if self.active {
            self.active = false;
            self.tracker.complete_batch(self.id, batch);
        }
    }
}

impl Drop for CommitGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.tracker
                .mark_unknown_inflight(self.id, self.barrier_slots);
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/commit_status.rs"]
mod tests;
