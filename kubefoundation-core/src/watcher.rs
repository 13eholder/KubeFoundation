mod cache;
mod forward;
mod publisher;
mod session;
mod sync;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use cache::ValueCache;
pub(crate) use publisher::run as run_publisher;
pub(crate) use session::SessionControl;
use session::{CloseState, SessionHandle};
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use session::{Session, SyncMsg};
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use sync::sync_task;
use tokio::sync::{broadcast, watch};
use tokio::task::AbortHandle;

use crate::Error;
use crate::command::{
    ChangePage, ChangePageLimit, Event, EventType, KeyValue, WatchFilter, event_bytes,
};
use crate::config::WatchConfig;
use crate::metrics::{
    WatchSnapshot, record_watch_cache_lookup, record_watch_session_killed, record_watch_snapshot,
};
use crate::mvcc::{CommitBatch, CommitStatus, Mvcc};
use crate::rev::CommitVersion;

const RECENT_PAGE_OVERHEAD: usize = 128;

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

struct RecentPage {
    start_rev: i64,
    page: Arc<ChangePage>,
    bytes: usize,
    published_at: Instant,
}

struct PublishGate {
    head: i64,
    recent_start: i64,
    recent_bytes: usize,
    recent: VecDeque<RecentPage>,
    page_tx: broadcast::Sender<Arc<ChangePage>>,
}

pub(crate) struct Watcher {
    mvcc: Arc<Mvcc>,
    commit_status: Arc<CommitStatus>,
    value_cache: ValueCache,
    stop: watch::Receiver<bool>,
    config: WatchConfig,
    publish_gate: Mutex<PublishGate>,
    head_tx: watch::Sender<i64>,
    progress_target: watch::Sender<i64>,
    sessions: Mutex<HashMap<u64, SessionHandle>>,
    active_sessions: AtomicUsize,
    next_session: AtomicU64,
    syncing_watchers: AtomicUsize,
    synced_watchers: AtomicUsize,
    prev_kv_watchers: AtomicUsize,
}

impl Watcher {
    pub(crate) fn new(
        mvcc: Arc<Mvcc>,
        initial_head: i64,
        stop: watch::Receiver<bool>,
        config: WatchConfig,
    ) -> Self {
        let commit_status = Arc::clone(mvcc.commit_status());
        let (page_tx, _) = broadcast::channel(config.broadcast_capacity);
        let (head_tx, _) = watch::channel(initial_head);
        let (progress_target, _) = watch::channel(initial_head);
        Self {
            mvcc,
            commit_status,
            value_cache: ValueCache::new(config.prev_kv_cache_bytes),
            stop,
            config,
            publish_gate: Mutex::new(PublishGate {
                head: initial_head,
                recent_start: initial_head + 1,
                recent_bytes: 0,
                recent: VecDeque::new(),
                page_tx,
            }),
            head_tx,
            progress_target,
            sessions: Mutex::new(HashMap::new()),
            active_sessions: AtomicUsize::new(0),
            next_session: AtomicU64::new(0),
            syncing_watchers: AtomicUsize::new(0),
            synced_watchers: AtomicUsize::new(0),
            prev_kv_watchers: AtomicUsize::new(0),
        }
    }

    pub(crate) fn commit_status(&self) -> &Arc<CommitStatus> {
        &self.commit_status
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
        *self.head_tx.borrow()
    }

    pub(crate) fn needs_prev_kv(&self) -> bool {
        self.prev_kv_watchers.load(Ordering::Acquire) > 0
    }

    fn subscribe(&self) -> (broadcast::Receiver<Arc<ChangePage>>, i64) {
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
        self.active_sessions.fetch_add(1, Ordering::Relaxed);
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

    fn take_session(&self, session_id: u64) -> Option<SessionHandle> {
        let handle = self
            .sessions
            .lock()
            .expect("watcher sessions lock poisoned")
            .remove(&session_id)?;
        self.active_sessions.fetch_sub(1, Ordering::Relaxed);
        Some(handle)
    }

    fn remove_session(&self, session_id: u64) -> Option<Arc<Mutex<CloseState>>> {
        let handle = self.take_session(session_id)?;
        if let Some(forwarder) = handle.forwarder {
            forwarder.abort();
        }
        Some(handle.close_state)
    }

    fn detach_session(&self, session_id: u64) {
        self.take_session(session_id);
    }

    fn close_session(&self, session_id: u64) {
        let Some(handle) = self.take_session(session_id) else {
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
        let (buffer_bytes, buffer_lag) = self.commit_status.metrics_snapshot();
        let recent_window = self
            .publish_gate
            .lock()
            .expect("watcher publish gate poisoned")
            .recent
            .front()
            .map_or(Duration::ZERO, |page| page.published_at.elapsed());
        record_watch_snapshot(WatchSnapshot {
            sessions: self.active_sessions.load(Ordering::Relaxed),
            syncing: self.syncing_watchers.load(Ordering::Relaxed),
            synced: self.synced_watchers.load(Ordering::Relaxed),
            head: self.head(),
            compact: self.mvcc.cached_compact_revision(),
            buffer_bytes,
            buffer_lag,
            recent_window,
        });
    }

    fn replay_recent(
        &self,
        start: i64,
        end: i64,
        filter: &WatchFilter,
    ) -> Option<Result<Vec<Arc<ChangePage>>, i64>> {
        let compact = self.mvcc.cached_compact_revision();
        if start < compact {
            return Some(Err(compact));
        }
        let gate = self
            .publish_gate
            .lock()
            .expect("watcher publish gate poisoned");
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

    pub(crate) async fn hydrate_commit_batches(
        &self,
        batches: &mut [CommitBatch],
        need_prev_kv: bool,
    ) -> Result<i64, Error> {
        let mut slice_latest: HashMap<Bytes, (i64, Option<KeyValue>)> = HashMap::new();
        let mut missing_locs: Vec<(usize, usize)> = Vec::new();
        let mut missing_keys: Vec<(Bytes, CommitVersion, i64)> = Vec::new();

        for (batch_idx, batch) in batches.iter_mut().enumerate() {
            let rev = batch.revision;
            for (ev_idx, (event, prev_commit, prev_rev)) in batch.events.iter_mut().enumerate() {
                event.kv.mod_revision = rev;
                if event.kind == EventType::Put && event.kv.create_revision == 0 {
                    event.kv.create_revision = rev;
                }
                if need_prev_kv && *prev_commit != CommitVersion::ZERO {
                    if let Some((cached_rev, cached_val)) = slice_latest.get(&event.kv.key)
                        && *cached_rev == *prev_rev
                    {
                        record_watch_cache_lookup(true);
                        event.prev_kv = cached_val.clone();
                    } else if let Some(kv) = self.value_cache.get(&event.kv.key, *prev_rev) {
                        record_watch_cache_lookup(true);
                        event.prev_kv = Some(kv);
                    } else {
                        record_watch_cache_lookup(false);
                        missing_locs.push((batch_idx, ev_idx));
                        missing_keys.push((event.kv.key.clone(), *prev_commit, rev));
                    }
                }
                let next_val = (event.kind == EventType::Put).then(|| event.kv.clone());
                slice_latest.insert(event.kv.key.clone(), (rev, next_val));
            }
        }

        let compact = if !missing_keys.is_empty() {
            let (compact, resolved) = self.mvcc.resolve_watch_values(&missing_keys).await?;
            for ((batch_idx, ev_idx), prev_kv) in missing_locs.into_iter().zip(resolved) {
                batches[batch_idx].events[ev_idx].0.prev_kv = prev_kv;
            }
            compact
        } else {
            self.mvcc.cached_compact_revision()
        };

        for batch in batches.iter() {
            for (event, _, _) in &batch.events {
                match event.kind {
                    EventType::Put => {
                        self.value_cache.insert(
                            event.kv.key.clone(),
                            event.kv.mod_revision,
                            event.kv.clone(),
                        );
                    }
                    EventType::Delete => self.value_cache.remove(&event.kv.key),
                }
            }
        }
        Ok(compact)
    }

    pub(crate) fn update_cache_from_page(&self, page: &ChangePage) {
        for event in &page.events {
            match event.kind {
                EventType::Put => {
                    self.value_cache.insert(
                        event.kv.key.clone(),
                        event.kv.mod_revision,
                        event.kv.clone(),
                    );
                }
                EventType::Delete => self.value_cache.remove(&event.kv.key),
            }
        }
    }

    pub(crate) fn publish(&self, page: ChangePage) {
        let rev = page.revision;
        let bytes = page
            .events
            .iter()
            .map(event_bytes)
            .sum::<usize>()
            .saturating_add(RECENT_PAGE_OVERHEAD);
        let page = Arc::new(page);
        let mut gate = self
            .publish_gate
            .lock()
            .expect("watcher publish gate poisoned");
        let _ = gate.page_tx.send(Arc::clone(&page));
        if rev > gate.head {
            let start_rev = gate.head + 1;
            gate.head = rev;
            if self.config.recent_max_pages > 0 && self.config.recent_bytes > 0 {
                gate.recent.push_back(RecentPage {
                    start_rev,
                    page,
                    bytes,
                    published_at: Instant::now(),
                });
                gate.recent_bytes += bytes;
                while gate.recent.len() > self.config.recent_max_pages
                    || gate.recent_bytes > self.config.recent_bytes
                {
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
impl Watcher {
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

    pub(crate) fn watcher_counts(&self) -> (usize, usize) {
        (
            self.syncing_watchers.load(Ordering::Relaxed),
            self.synced_watchers.load(Ordering::Relaxed),
        )
    }
}
