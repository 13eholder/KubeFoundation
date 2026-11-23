mod cache;
mod forward;
mod session;
mod sync;
mod tailer;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cache::WatchCache;
pub(crate) use session::SessionControl;
use session::{Handle, SessionEntry};
pub(crate) use tailer::run as run_tailer;
use tokio::sync::{Notify, watch};

use crate::Error;
use crate::command::Event;
use crate::config::WatchConfig;
use crate::metrics::record_watch_snapshot;
use crate::mvcc::{Mvcc, WatchPage, WatchPageLimit};

pub(crate) enum StreamMsg {
    Created {
        id: i64,
        revision: i64,
    },
    Event {
        id: i64,
        revision: i64,
        events: Vec<Event>,
    },
    Progress {
        id: i64,
        revision: i64,
    },
    Canceled {
        id: i64,
        revision: i64,
        compact_revision: i64,
    },
}

struct Inner {
    cache: WatchCache,
    sessions: HashMap<u64, SessionEntry>,
    next_session: u64,
}

pub(crate) struct Watcher {
    mvcc: Arc<Mvcc>,
    stop: watch::Receiver<bool>,
    config: WatchConfig,
    inner: Mutex<Inner>,
    changed: Notify,
    progress_poke: Notify,
}

impl Watcher {
    pub(crate) async fn new(
        mvcc: Arc<Mvcc>,
        stop: watch::Receiver<bool>,
        config: WatchConfig,
    ) -> Result<Self, Error> {
        let (head, _) = mvcc.change_head().await?;
        Ok(Self {
            mvcc,
            stop,
            config,
            inner: Mutex::new(Inner {
                cache: WatchCache::new(head, config.cache_bytes),
                sessions: HashMap::new(),
                next_session: 0,
            }),
            changed: Notify::new(),
            progress_poke: Notify::new(),
        })
    }

    pub(crate) fn poke_progress(&self) {
        self.progress_poke.notify_one();
    }

    pub(crate) async fn wait_progress_poke(&self) {
        self.progress_poke.notified().await;
    }

    pub(crate) fn event_queue(&self) -> usize {
        self.config.event_queue
    }

    pub(crate) fn output_queue(&self) -> usize {
        self.config.output_queue
    }

    pub(crate) fn page_limit(&self) -> WatchPageLimit {
        WatchPageLimit {
            page_bytes: self.config.page_bytes,
            bucket_page: self.config.bucket_page,
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        *self.stop.borrow()
    }

    pub(crate) fn subscribe_stop(&self) -> watch::Receiver<bool> {
        self.stop.clone()
    }

    pub(crate) fn head(&self) -> i64 {
        self.inner.lock().expect("watcher lock poisoned").cache.head
    }

    pub(crate) fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.config.poll_interval_ms)
    }

    pub(crate) fn record_snapshot(&self) {
        let (sessions, syncing, synced, cache_bytes, cache_entries, head, compacted) = {
            let inner = self.inner.lock().expect("watcher lock poisoned");
            let mut syncing = 0;
            let mut synced = 0;
            for entry in inner.sessions.values() {
                for handle in entry.handles.values() {
                    match handle {
                        Handle::Syncing(_) => syncing += 1,
                        Handle::Synced(_) => synced += 1,
                    }
                }
            }
            (
                inner.sessions.len(),
                syncing,
                synced,
                inner.cache.bytes,
                inner.cache.entries.len(),
                inner.cache.head,
                inner.cache.compacted(),
            )
        };
        record_watch_snapshot(
            sessions,
            syncing,
            synced,
            cache_bytes,
            cache_entries,
            head,
            compacted,
        );
    }

    pub(crate) fn publish(&self, page: WatchPage) {
        self.inner
            .lock()
            .expect("watcher lock poisoned")
            .cache
            .publish(page);
        self.changed.notify_waiters();
    }

    pub(crate) async fn wait_head(&self, target: i64) {
        let mut stop = self.stop.clone();
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.head() >= target || *stop.borrow() {
                return;
            }
            tokio::select! {
                biased;
                _ = stop.changed() => return,
                _ = &mut notified => {}
            }
        }
    }
}
