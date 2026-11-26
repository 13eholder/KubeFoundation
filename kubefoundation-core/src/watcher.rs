mod cache;
mod forward;
mod gate;
mod progress;
mod publisher;
mod stream;
mod sync;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use gate::PublishGate;
pub(crate) use publisher::run as run_publisher;
pub(crate) use stream::WatchStreamControl;
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use stream::{SyncMsg, WatchStreamReceiver};
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use sync::sync_task;
use tokio::sync::{broadcast, watch};

use crate::command::{ChangePage, ChangePageLimit, Event};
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

pub(crate) struct Watcher {
    mvcc: Arc<Mvcc>,
    commit_tracker: Arc<CommitTracker>,
    stop: watch::Receiver<bool>,
    config: WatchConfig,
    gate: PublishGate,
    progress_target: watch::Sender<i64>,
    active_sessions: AtomicUsize,
    syncing_watchers: AtomicUsize,
    synced_watchers: AtomicUsize,
    prev_kv_watchers: AtomicUsize,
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
        let (progress_target, _) = watch::channel(initial_head);
        Self {
            mvcc,
            commit_tracker,
            stop,
            config,
            gate: PublishGate::new(initial_head, config.broadcast_capacity),
            progress_target,
            active_sessions: AtomicUsize::new(0),
            syncing_watchers: AtomicUsize::new(0),
            synced_watchers: AtomicUsize::new(0),
            prev_kv_watchers: AtomicUsize::new(0),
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
        self.gate.head()
    }

    pub(crate) fn needs_prev_kv(&self) -> bool {
        self.prev_kv_watchers.load(Ordering::Acquire) > 0
    }

    pub(crate) fn has_progress_notify_watchers(&self) -> bool {
        self.progress_notify_watchers.load(Ordering::Acquire) > 0
    }

    fn subscribe(&self) -> (broadcast::Receiver<Arc<ChangePage>>, i64) {
        self.gate.subscribe()
    }

    fn enter_session(&self) {
        self.active_sessions.fetch_add(1, Ordering::Relaxed);
    }

    fn exit_session(&self) {
        self.active_sessions.fetch_sub(1, Ordering::Relaxed);
    }

    fn adjust_watchers(
        &self,
        syncing: isize,
        synced: isize,
        prev_kv: isize,
        progress_notify: isize,
    ) {
        adjust_counter(&self.syncing_watchers, syncing, Ordering::Relaxed);
        adjust_counter(&self.synced_watchers, synced, Ordering::Relaxed);
        adjust_counter(&self.prev_kv_watchers, prev_kv, Ordering::Release);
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
            recent_window: self.gate.recent_window(),
        });
    }

    pub(crate) fn publish(&self, page: ChangePage) {
        self.gate
            .publish(page, self.config.recent_max_pages, self.config.recent_bytes);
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
        self.gate.wait_head(target, self.stop.clone()).await;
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

    pub(crate) fn prev_kv_watchers(&self) -> usize {
        self.prev_kv_watchers.load(Ordering::Acquire)
    }
}
