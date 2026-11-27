mod progress;
mod publisher;
mod stream;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) use publisher::run as run_publisher;
pub(crate) use stream::{SessionError, StreamCmd};
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use stream::{WatchStreamControl, WatchStreamReceiver};
use tokio::sync::{broadcast, watch};

use crate::command::{ChangePage, ChangePageLimit, ENTRY_OVERHEAD_BYTES, Event, event_bytes};
use crate::commit::CommitTracker;
use crate::config::WatchConfig;
use crate::metrics::{WatchSnapshot, record_watch_snapshot};
use crate::mvcc::Mvcc;

pub(crate) enum StreamMsg {
    Created {
        watch_id: i64,
        revision: i64,
    },
    Event {
        watch_id: i64,
        revision: i64,
        events: Vec<Event>,
    },
    Progress {
        watch_id: i64,
        revision: i64,
    },
    Canceled {
        watch_id: i64,
        revision: i64,
        compact_revision: i64,
    },
}

struct RecentPage {
    start_rev: i64,
    page: Arc<ChangePage>,
    bytes: usize,
    published_at: Instant,
}

struct PublishState {
    recent_start: i64,
    recent_bytes: usize,
    recent: VecDeque<RecentPage>,
    page_tx: broadcast::Sender<Arc<ChangePage>>,
}

pub(crate) struct Watcher {
    mvcc: Arc<Mvcc>,
    commit_tracker: Arc<CommitTracker>,
    stop: watch::Receiver<bool>,
    config: WatchConfig,
    publish: Mutex<PublishState>,
    head: AtomicI64,
    progress_target: watch::Sender<i64>,
    active_sessions: AtomicUsize,
    syncing_watchers: AtomicUsize,
    synced_watchers: AtomicUsize,
    progress_notify_watchers: AtomicUsize,
}

impl Watcher {
    pub(crate) fn new(
        mvcc: Arc<Mvcc>,
        commit_tracker: Arc<CommitTracker>,
        initial_head: i64,
        stop: watch::Receiver<bool>,
        config: WatchConfig,
    ) -> Self {
        let (page_tx, _) = broadcast::channel(config.broadcast_capacity);
        let (progress_target, _) = watch::channel(initial_head);
        Self {
            mvcc,
            commit_tracker,
            stop,
            config,
            publish: Mutex::new(PublishState {
                recent_start: initial_head + 1,
                recent_bytes: 0,
                recent: VecDeque::new(),
                page_tx,
            }),
            head: AtomicI64::new(initial_head),
            progress_target,
            active_sessions: AtomicUsize::new(0),
            syncing_watchers: AtomicUsize::new(0),
            synced_watchers: AtomicUsize::new(0),
            progress_notify_watchers: AtomicUsize::new(0),
        }
    }

    pub(crate) fn commit_tracker(&self) -> &Arc<CommitTracker> {
        &self.commit_tracker
    }

    pub(crate) fn request_progress(&self, target: i64) {
        self.progress_target.send_if_modified(|current| {
            if target > *current {
                *current = target;
                true
            } else {
                false
            }
        });
    }

    pub(crate) fn subscribe_progress_target(&self) -> watch::Receiver<i64> {
        self.progress_target.subscribe()
    }

    pub(crate) fn page_limit(&self) -> ChangePageLimit {
        ChangePageLimit {
            page_bytes: self.config.page_bytes,
            bucket_page: self.config.bucket_page,
        }
    }

    pub(crate) fn sync_page_limit(&self) -> ChangePageLimit {
        ChangePageLimit {
            page_bytes: self.config.page_bytes,
            bucket_page: self.config.sync_bucket_page,
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        *self.stop.borrow()
    }

    pub(crate) fn subscribe_stop(&self) -> watch::Receiver<bool> {
        self.stop.clone()
    }

    pub(crate) fn head(&self) -> i64 {
        self.head.load(Ordering::Acquire)
    }

    pub(crate) fn has_progress_notify_watchers(&self) -> bool {
        self.progress_notify_watchers.load(Ordering::Acquire) > 0
    }

    fn subscribe(&self) -> (broadcast::Receiver<Arc<ChangePage>>, i64) {
        let publish = self.publish.lock().expect("watcher publish state poisoned");
        (publish.page_tx.subscribe(), self.head())
    }

    fn replay_recent(
        &self,
        start: i64,
        end: i64,
        cached_compact: i64,
    ) -> Option<Result<Vec<Arc<ChangePage>>, i64>> {
        if start < cached_compact {
            return Some(Err(cached_compact));
        }
        let publish = self.publish.lock().expect("watcher publish state poisoned");
        if end > self.head() || start < publish.recent_start {
            return None;
        }
        let mut pages = Vec::new();
        for entry in &publish.recent {
            if entry.page.revision < start || entry.start_rev > end {
                continue;
            }
            if entry.page.compacted && start < entry.page.compact_revision {
                return Some(Err(entry.page.compact_revision));
            }
            pages.push(Arc::clone(&entry.page));
        }
        Some(Ok(pages))
    }

    fn recent_window(&self) -> Duration {
        self.publish
            .lock()
            .expect("watcher publish state poisoned")
            .recent
            .front()
            .map_or(Duration::ZERO, |page| page.published_at.elapsed())
    }

    fn enter_session(&self) {
        self.active_sessions.fetch_add(1, Ordering::Relaxed);
    }

    fn exit_session(&self) {
        self.active_sessions.fetch_sub(1, Ordering::Relaxed);
    }

    fn adjust_watchers(&self, syncing: isize, synced: isize, progress_notify: isize) {
        adjust_counter(&self.syncing_watchers, syncing, Ordering::Relaxed);
        adjust_counter(&self.synced_watchers, synced, Ordering::Relaxed);
        adjust_counter(
            &self.progress_notify_watchers,
            progress_notify,
            Ordering::Release,
        );
    }

    pub(crate) fn record_snapshot(&self) {
        let (buffer_bytes, buffer_lag) = self.commit_tracker.metrics_snapshot();
        record_watch_snapshot(WatchSnapshot {
            sessions: self.active_sessions.load(Ordering::Relaxed),
            syncing: self.syncing_watchers.load(Ordering::Relaxed),
            synced: self.synced_watchers.load(Ordering::Relaxed),
            head: self.head(),
            compact: self.mvcc.cached_compact_revision(),
            buffer_bytes,
            buffer_lag,
            recent_window: self.recent_window(),
        });
    }

    pub(crate) fn publish(&self, page: ChangePage) {
        let rev = page.revision;
        let bytes = page
            .events
            .iter()
            .map(event_bytes)
            .sum::<usize>()
            .saturating_add(ENTRY_OVERHEAD_BYTES);
        let page = Arc::new(page);
        let mut publish = self.publish.lock().expect("watcher publish state poisoned");
        let _ = publish.page_tx.send(Arc::clone(&page));
        let cur_head = self.head.load(Ordering::Relaxed);
        if rev > cur_head {
            let start_rev = cur_head + 1;
            let recent_max_pages = self.config.recent_max_pages;
            let recent_bytes = self.config.recent_bytes;
            if recent_max_pages > 0 && recent_bytes > 0 {
                publish.recent.push_back(RecentPage {
                    start_rev,
                    page,
                    bytes,
                    published_at: Instant::now(),
                });
                publish.recent_bytes += bytes;
                while publish.recent.len() > recent_max_pages || publish.recent_bytes > recent_bytes
                {
                    let Some(old) = publish.recent.pop_front() else {
                        break;
                    };
                    publish.recent_bytes -= old.bytes;
                }
                publish.recent_start = publish.recent.front().map_or(rev + 1, |p| p.start_rev);
            } else {
                publish.recent.clear();
                publish.recent_bytes = 0;
                publish.recent_start = rev + 1;
            }
            self.head.store(rev, Ordering::Release);
        }
    }
}

fn adjust_counter(counter: &AtomicUsize, delta: isize, order: Ordering) {
    if delta > 0 {
        counter.fetch_add(delta as usize, order);
    } else if delta < 0 {
        counter.fetch_sub(delta.unsigned_abs(), order);
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Watcher {
    pub(crate) async fn wait_head(&self, target: i64) {
        let (mut rx, head) = self.subscribe();
        let mut stop = self.subscribe_stop();
        if head >= target || *stop.borrow() {
            return;
        }
        loop {
            if self.head() >= target || *stop.borrow() {
                return;
            }
            tokio::select! {
                biased;
                _ = crate::util::wait_stop(&mut stop) => return,
                res = rx.recv() => match res {
                    Ok(page) if page.revision >= target => return,
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => return,
                },
            }
        }
    }

    pub(crate) fn active_sessions(&self) -> usize {
        self.active_sessions.load(Ordering::Relaxed)
    }

    pub(crate) fn watcher_counts(&self) -> (usize, usize) {
        (
            self.syncing_watchers.load(Ordering::Relaxed),
            self.synced_watchers.load(Ordering::Relaxed),
        )
    }
}
