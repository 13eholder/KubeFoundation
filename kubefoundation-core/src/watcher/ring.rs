use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::command::{ChangePage, ENTRY_OVERHEAD_BYTES, event_bytes};

struct RingEntry {
    start_rev: i64,
    page: Arc<ChangePage>,
    bytes: usize,
    published_at: Instant,
}

struct RingInner {
    head_rev: i64,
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
        let bytes = page
            .events
            .iter()
            .map(event_bytes)
            .sum::<usize>()
            .saturating_add(ENTRY_OVERHEAD_BYTES);
        let page = Arc::new(page);
        let next_seq = {
            let mut inner = self.inner.write().expect("page ring lock poisoned");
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

    pub(super) fn replay_range(
        &self,
        start: i64,
        end: i64,
        cached_compact: i64,
    ) -> Option<Result<Vec<Arc<ChangePage>>, i64>> {
        if start < cached_compact {
            return Some(Err(cached_compact));
        }
        if start > end {
            return Some(Ok(Vec::new()));
        }
        let inner = self.inner.read().expect("page ring lock poisoned");
        if end > inner.head_rev || start < inner.start_rev() {
            return None;
        }
        let first_idx = inner
            .pages
            .partition_point(|entry| entry.page.revision < start);
        let mut pages = Vec::new();
        for entry in inner.pages.iter().skip(first_idx) {
            if entry.start_rev > end {
                break;
            }
            if entry.page.compacted && start < entry.page.compact_revision {
                return Some(Err(entry.page.compact_revision));
            }
            if !entry.page.events.is_empty() {
                pages.push(Arc::clone(&entry.page));
            }
        }
        Some(Ok(pages))
    }

    pub(super) fn window(&self) -> Duration {
        self.inner
            .read()
            .expect("page ring lock poisoned")
            .pages
            .front()
            .map_or(Duration::ZERO, |entry| entry.published_at.elapsed())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/watch_ring.rs"]
mod tests;
