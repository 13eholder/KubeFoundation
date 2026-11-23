mod forward;
mod session;
mod sync;
mod tailer;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) use session::SessionControl;
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use session::SyncMsg;
use session::{CloseState, SessionHandle};
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use sync::sync_task;
pub(crate) use tailer::run as run_tailer;
use tokio::sync::{broadcast, watch};
use tokio::task::AbortHandle;

use crate::Error;
use crate::command::Event;
use crate::config::WatchConfig;
use crate::metrics::{record_watch_session_killed, record_watch_snapshot};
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

struct PublishGate {
    head: i64,
    page_tx: broadcast::Sender<Arc<WatchPage>>,
}

pub(crate) struct Watcher {
    mvcc: Arc<Mvcc>,
    stop: watch::Receiver<bool>,
    config: WatchConfig,
    publish_gate: Mutex<PublishGate>,
    head_tx: watch::Sender<i64>,
    progress_target: watch::Sender<i64>,
    sessions: Mutex<HashMap<u64, SessionHandle>>,
    next_session: AtomicU64,
    syncing_watchers: AtomicUsize,
    synced_watchers: AtomicUsize,
    prev_kv_watchers: AtomicUsize,
}

impl Watcher {
    pub(crate) async fn new(
        mvcc: Arc<Mvcc>,
        stop: watch::Receiver<bool>,
        config: WatchConfig,
    ) -> Result<Self, Error> {
        let head = mvcc.current_revision().await?;
        let (page_tx, _) = broadcast::channel(config.broadcast_capacity);
        let (head_tx, _) = watch::channel(head);
        let (progress_target, _) = watch::channel(head);
        Ok(Self {
            mvcc,
            stop,
            config,
            publish_gate: Mutex::new(PublishGate { head, page_tx }),
            head_tx,
            progress_target,
            sessions: Mutex::new(HashMap::new()),
            next_session: AtomicU64::new(0),
            syncing_watchers: AtomicUsize::new(0),
            synced_watchers: AtomicUsize::new(0),
            prev_kv_watchers: AtomicUsize::new(0),
        })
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
        *self.head_tx.borrow()
    }

    pub(crate) fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.config.poll_interval_ms)
    }

    pub(crate) fn needs_prev_kv(&self) -> bool {
        self.prev_kv_watchers.load(Ordering::Acquire) > 0
    }

    fn subscribe(&self) -> (broadcast::Receiver<Arc<WatchPage>>, i64) {
        let gate = self
            .publish_gate
            .lock()
            .expect("watcher publish gate poisoned");
        (gate.page_tx.subscribe(), gate.head)
    }

    fn add_syncing(&self, prev_kv: bool) {
        self.syncing_watchers.fetch_add(1, Ordering::Relaxed);
        if prev_kv {
            self.prev_kv_watchers.fetch_add(1, Ordering::Release);
        }
    }

    fn add_synced(&self, prev_kv: bool) {
        self.synced_watchers.fetch_add(1, Ordering::Relaxed);
        if prev_kv {
            self.prev_kv_watchers.fetch_add(1, Ordering::Release);
        }
    }

    fn sub_syncing(&self, prev_kv: bool) {
        self.syncing_watchers.fetch_sub(1, Ordering::Relaxed);
        if prev_kv {
            self.prev_kv_watchers.fetch_sub(1, Ordering::Release);
        }
    }

    fn sub_synced(&self, prev_kv: bool) {
        self.synced_watchers.fetch_sub(1, Ordering::Relaxed);
        if prev_kv {
            self.prev_kv_watchers.fetch_sub(1, Ordering::Release);
        }
    }

    fn promote_to_synced(&self) {
        self.syncing_watchers.fetch_sub(1, Ordering::Relaxed);
        self.synced_watchers.fetch_add(1, Ordering::Relaxed);
    }

    fn downgrade_to_syncing(&self) {
        self.synced_watchers.fetch_sub(1, Ordering::Relaxed);
        self.syncing_watchers.fetch_add(1, Ordering::Relaxed);
    }

    fn register_session(&self, close_state: Arc<Mutex<CloseState>>) -> u64 {
        let session_id = self.next_session.fetch_add(1, Ordering::Relaxed);
        self.sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .insert(
                session_id,
                SessionHandle {
                    forwarder: None,
                    close_state,
                },
            );
        session_id
    }

    fn attach_forwarder(&self, session_id: u64, forwarder: AbortHandle) {
        let mut sessions = self
            .sessions
            .lock()
            .expect("watcher sessions lock poisoned");
        if let Some(handle) = sessions.get_mut(&session_id) {
            handle.forwarder = Some(forwarder);
        } else {
            forwarder.abort();
        }
    }

    fn remove_session(&self, session_id: u64) -> Option<Arc<Mutex<CloseState>>> {
        let handle = self
            .sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .remove(&session_id)?;
        if let Some(forwarder) = handle.forwarder {
            forwarder.abort();
        }
        Some(handle.close_state)
    }

    fn detach_session(&self, session_id: u64) {
        self.sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .remove(&session_id);
    }

    fn close_session(&self, session_id: u64) {
        let Some(handle) = self
            .sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .remove(&session_id)
        else {
            return;
        };
        let mut state = handle.close_state.lock().expect("watcher lock poisoned");
        if matches!(*state, CloseState::Open) {
            *state = CloseState::Closed;
        }
    }

    fn kill_session(&self, session_id: u64, error: Error, reason: &'static str) {
        if let Some(close_state) = self.remove_session(session_id) {
            *close_state.lock().expect("watcher lock poisoned") = CloseState::Killed(error);
            record_watch_session_killed(reason);
        }
    }

    pub(crate) fn record_snapshot(&self) {
        let sessions = self
            .sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .len();
        record_watch_snapshot(
            sessions,
            self.syncing_watchers.load(Ordering::Relaxed),
            self.synced_watchers.load(Ordering::Relaxed),
            self.head(),
            self.mvcc.cached_compact_revision(),
        );
    }

    pub(crate) fn publish(&self, page: WatchPage) {
        let rev = page.revision;
        let page = Arc::new(page);
        let mut gate = self
            .publish_gate
            .lock()
            .expect("watcher publish gate poisoned");
        let _ = gate.page_tx.send(page);
        if rev > gate.head {
            gate.head = rev;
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

    pub(crate) async fn wait_head(&self, target: i64) {
        let mut head = self.head_tx.subscribe();
        let mut stop = self.stop.clone();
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

#[cfg(all(test, feature = "fdb-tests"))]
impl Watcher {
    pub(crate) fn watcher_counts(&self) -> (usize, usize) {
        (
            self.syncing_watchers.load(Ordering::Relaxed),
            self.synced_watchers.load(Ordering::Relaxed),
        )
    }
}
