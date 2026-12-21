// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::command::{ChangePage, ENTRY_OVERHEAD_BYTES, Event};

struct RingEntry {
    start_rev: i64,
    page: Arc<ChangePage>,
    bytes: usize,
    published_at: Instant,
}

struct RingInner {
    head_rev: i64,
    max_compact_rev: i64,
    base_seq: u64,
    next_seq: u64,
    total_bytes: usize,
    pages: VecDeque<RingEntry>,
}

impl RingInner {
    fn start_rev(&self) -> i64 {
        self.pages
            .front()
            .map_or(self.head_rev.saturating_add(1), |entry| entry.start_rev)
    }
}

pub(super) enum RingPoll {
    CaughtUp,
    Page(Arc<ChangePage>),
    Evicted {
        new_seq: u64,
        new_head: i64,
        ring_start_rev: i64,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ReplayStart {
    Compacted(i64),
    Done,
    FromSeq(u64),
    Miss,
}

pub(super) enum ReplayStep {
    Compacted(i64),
    Done,
    Evicted,
    Page(Arc<ChangePage>),
}

/// Byte-bounded ring buffer of complete-revision [`ChangePage`] entries indexed by monotonic `seq`.
///
/// Setting `max_bytes == 0` disables in-memory retention so lagging watchers replay from storage.
/// Eviction always retains at least the latest page and drops evicted pages outside the `RwLock`.
pub(super) struct PageRing {
    max_bytes: usize,
    head: AtomicI64,
    start_rev: AtomicI64,
    inner: RwLock<RingInner>,
    seq_tx: watch::Sender<u64>,
}

impl PageRing {
    pub(super) fn new(initial_head: i64, max_bytes: usize) -> Self {
        let initial_start = initial_head.saturating_add(1);
        let (seq_tx, _) = watch::channel(0);
        Self {
            max_bytes,
            head: AtomicI64::new(initial_head),
            start_rev: AtomicI64::new(initial_start),
            inner: RwLock::new(RingInner {
                head_rev: initial_head,
                max_compact_rev: 0,
                base_seq: 0,
                next_seq: 0,
                total_bytes: 0,
                pages: VecDeque::new(),
            }),
            seq_tx,
        }
    }

    pub(super) fn head(&self) -> i64 {
        self.head.load(Ordering::Acquire)
    }

    pub(super) fn start_rev(&self) -> i64 {
        self.start_rev.load(Ordering::Acquire)
    }

    pub(super) fn subscribe(&self) -> (watch::Receiver<u64>, u64, i64) {
        let inner = self.inner.read().expect("page ring lock poisoned");
        (self.seq_tx.subscribe(), inner.next_seq, inner.head_rev)
    }

    pub(super) fn push(&self, page: ChangePage) {
        let payload = page.events.iter().map(Event::payload_bytes).sum();
        self.push_with_payload(page, payload);
    }

    pub(super) fn push_with_payload(&self, page: ChangePage, payload: usize) {
        let bytes = ENTRY_OVERHEAD_BYTES + page.events.capacity() * size_of::<Event>() + payload;
        let page = Arc::new(page);
        let mut evicted = Vec::new();
        let next_seq = {
            let mut inner = self.inner.write().expect("page ring lock poisoned");
            if page.compacted {
                inner.max_compact_rev = inner.max_compact_rev.max(page.compact_revision);
            }
            let next_head = inner.head_rev.max(page.revision);
            let start_rev = inner.head_rev.saturating_add(1);
            inner.next_seq += 1;
            if self.max_bytes > 0 {
                inner.pages.push_back(RingEntry {
                    start_rev,
                    page,
                    bytes,
                    published_at: Instant::now(),
                });
                inner.total_bytes += bytes;
                while inner.pages.len() > 1 && inner.total_bytes > self.max_bytes {
                    let old = inner.pages.pop_front().expect("ring has multiple pages");
                    inner.total_bytes -= old.bytes;
                    inner.base_seq += 1;
                    evicted.push(old);
                }
            } else {
                inner.base_seq = inner.next_seq;
            }
            inner.head_rev = next_head;
            self.head.store(next_head, Ordering::Release);
            self.start_rev.store(inner.start_rev(), Ordering::Release);
            inner.next_seq
        };
        self.seq_tx.send_replace(next_seq);
        drop(evicted);
    }

    pub(super) fn poll_seq(&self, cursor_seq: u64) -> RingPoll {
        let inner = self.inner.read().expect("page ring lock poisoned");
        if cursor_seq >= inner.next_seq {
            return RingPoll::CaughtUp;
        }
        if cursor_seq < inner.base_seq {
            return RingPoll::Evicted {
                new_seq: inner.next_seq,
                new_head: inner.head_rev,
                ring_start_rev: inner.start_rev(),
            };
        }
        let idx = (cursor_seq - inner.base_seq) as usize;
        RingPoll::Page(Arc::clone(&inner.pages[idx].page))
    }

    pub(super) fn locate_replay(&self, start: i64, end: i64, cached_compact: i64) -> ReplayStart {
        if start < cached_compact {
            return ReplayStart::Compacted(cached_compact);
        }
        let inner = self.inner.read().expect("page ring lock poisoned");
        let compact = cached_compact.max(inner.max_compact_rev);
        if start < compact {
            return ReplayStart::Compacted(compact);
        }
        if start > end {
            return ReplayStart::Done;
        }
        if end > inner.head_rev || start < inner.start_rev() {
            return ReplayStart::Miss;
        }
        let first_idx = inner
            .pages
            .partition_point(|entry| entry.page.revision < start);
        match inner.pages.get(first_idx) {
            Some(entry) if entry.start_rev <= end => {
                ReplayStart::FromSeq(inner.base_seq + first_idx as u64)
            }
            _ => ReplayStart::Done,
        }
    }

    pub(super) fn poll_replay(
        &self,
        seq: u64,
        next_rev: i64,
        end: i64,
        cached_compact: i64,
    ) -> ReplayStep {
        if next_rev < cached_compact {
            return ReplayStep::Compacted(cached_compact);
        }
        let inner = self.inner.read().expect("page ring lock poisoned");
        let compact = cached_compact.max(inner.max_compact_rev);
        if next_rev < compact {
            return ReplayStep::Compacted(compact);
        }
        if next_rev > end {
            return ReplayStep::Done;
        }
        if seq < inner.base_seq {
            return ReplayStep::Evicted;
        }
        if seq >= inner.next_seq {
            return ReplayStep::Done;
        }
        let entry = &inner.pages[(seq - inner.base_seq) as usize];
        if entry.start_rev > end {
            return ReplayStep::Done;
        }
        if entry.page.compacted && next_rev < entry.page.compact_revision {
            return ReplayStep::Compacted(entry.page.compact_revision);
        }
        ReplayStep::Page(Arc::clone(&entry.page))
    }

    pub(super) fn stats(&self) -> (usize, Duration) {
        let inner = self.inner.read().expect("page ring lock poisoned");
        let window = inner
            .pages
            .front()
            .map_or(Duration::ZERO, |entry| entry.published_at.elapsed());
        (inner.total_bytes, window)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/watch_ring.rs"]
mod tests;
