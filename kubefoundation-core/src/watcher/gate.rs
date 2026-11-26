use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, watch};

use crate::command::{ChangePage, ENTRY_OVERHEAD_BYTES, WatchFilter, event_bytes};

struct RecentPage {
    start_rev: i64,
    page: Arc<ChangePage>,
    bytes: usize,
    published_at: Instant,
}

struct GateInner {
    head: i64,
    recent_start: i64,
    recent_bytes: usize,
    recent: VecDeque<RecentPage>,
    page_tx: broadcast::Sender<Arc<ChangePage>>,
}

pub(super) struct PublishGate {
    inner: Mutex<GateInner>,
    head_tx: watch::Sender<i64>,
}

impl PublishGate {
    pub(super) fn new(initial_head: i64, broadcast_capacity: usize) -> Self {
        let (page_tx, _) = broadcast::channel(broadcast_capacity);
        let (head_tx, _) = watch::channel(initial_head);
        Self {
            inner: Mutex::new(GateInner {
                head: initial_head,
                recent_start: initial_head + 1,
                recent_bytes: 0,
                recent: VecDeque::new(),
                page_tx,
            }),
            head_tx,
        }
    }

    pub(super) fn head(&self) -> i64 {
        *self.head_tx.borrow()
    }

    pub(super) fn subscribe(&self) -> (broadcast::Receiver<Arc<ChangePage>>, i64) {
        let gate = self.inner.lock().expect("watcher publish gate poisoned");
        (gate.page_tx.subscribe(), gate.head)
    }

    pub(super) fn recent_window(&self) -> Duration {
        self.inner
            .lock()
            .expect("watcher publish gate poisoned")
            .recent
            .front()
            .map_or(Duration::ZERO, |page| page.published_at.elapsed())
    }

    pub(super) fn replay_recent(
        &self,
        start: i64,
        end: i64,
        filter: &WatchFilter,
    ) -> Option<Result<Vec<Arc<ChangePage>>, i64>> {
        let gate = self.inner.lock().expect("watcher publish gate poisoned");
        if end > gate.head || start < gate.recent_start {
            return None;
        }
        let mut pages = Vec::new();
        for entry in &gate.recent {
            if entry.page.revision < start || entry.start_rev > end {
                continue;
            }
            if start < entry.page.compact_revision {
                return Some(Err(entry.page.compact_revision));
            }
            if filter.prev_kv
                && !entry.page.has_prev_kv
                && entry
                    .page
                    .events
                    .iter()
                    .any(|event| filter.matches(event, start))
            {
                return None;
            }
            pages.push(Arc::clone(&entry.page));
        }
        Some(Ok(pages))
    }

    pub(super) fn publish(&self, page: ChangePage, recent_max_pages: usize, recent_bytes: usize) {
        let rev = page.revision;
        let bytes = page
            .events
            .iter()
            .map(event_bytes)
            .sum::<usize>()
            .saturating_add(ENTRY_OVERHEAD_BYTES);
        let page = Arc::new(page);
        let mut gate = self.inner.lock().expect("watcher publish gate poisoned");
        let _ = gate.page_tx.send(Arc::clone(&page));
        if rev > gate.head {
            let start_rev = gate.head + 1;
            gate.head = rev;
            if recent_max_pages > 0 && recent_bytes > 0 {
                gate.recent.push_back(RecentPage {
                    start_rev,
                    page,
                    bytes,
                    published_at: Instant::now(),
                });
                gate.recent_bytes += bytes;
                while gate.recent.len() > recent_max_pages || gate.recent_bytes > recent_bytes {
                    let Some(old) = gate.recent.pop_front() else {
                        break;
                    };
                    gate.recent_bytes -= old.bytes;
                }
                gate.recent_start = gate.recent.front().map_or(gate.head + 1, |p| p.start_rev);
            } else {
                gate.recent.clear();
                gate.recent_bytes = 0;
                gate.recent_start = gate.head + 1;
            }
            self.head_tx.send_if_modified(|current| {
                if rev > *current {
                    *current = rev;
                    true
                } else {
                    false
                }
            });
        }
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl PublishGate {
    pub(super) async fn wait_head(&self, target: i64, mut stop: watch::Receiver<bool>) {
        let mut head = self.head_tx.subscribe();
        loop {
            if *head.borrow_and_update() >= target || *stop.borrow() {
                return;
            }
            tokio::select! {
                biased;
                _ = stop.changed() => return,
                res = head.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
            }
        }
    }
}
