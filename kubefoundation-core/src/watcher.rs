mod cache;
mod forward;
mod gate;
mod publisher;
mod registry;
mod session;
mod sync;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use cache::ValueCache;
use gate::PublishGate;
pub(crate) use publisher::run as run_publisher;
use registry::SessionRegistry;
pub(crate) use session::SessionControl;
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use session::{SessionReceiver, SyncMsg};
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use sync::sync_task;
use tokio::sync::{broadcast, watch};

use crate::Error;
use crate::command::{ChangePage, ChangePageLimit, Event, EventType, KeyValue, WatchFilter};
use crate::config::WatchConfig;
use crate::metrics::{WatchSnapshot, record_watch_cache_lookup, record_watch_snapshot};
use crate::mvcc::{CommitBatch, CommitStatus, Mvcc};
use crate::rev::CommitVersion;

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

pub(crate) struct Watcher {
    mvcc: Arc<Mvcc>,
    commit_status: Arc<CommitStatus>,
    value_cache: ValueCache,
    stop: watch::Receiver<bool>,
    config: WatchConfig,
    gate: PublishGate,
    progress_target: watch::Sender<i64>,
    registry: SessionRegistry,
    syncing_watchers: AtomicUsize,
    synced_watchers: AtomicUsize,
    prev_kv_watchers: AtomicUsize,
}

impl Watcher {
    pub(crate) fn new(
        mvcc: Arc<Mvcc>,
        commit_status: Arc<CommitStatus>,
        initial_head: i64,
        stop: watch::Receiver<bool>,
        config: WatchConfig,
    ) -> Self {
        let (progress_target, _) = watch::channel(initial_head);
        Self {
            mvcc,
            commit_status,
            value_cache: ValueCache::new(config.prev_kv_cache_bytes),
            stop,
            config,
            gate: PublishGate::new(initial_head, config.broadcast_capacity),
            progress_target,
            registry: SessionRegistry::new(),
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
        self.gate.head()
    }

    pub(crate) fn needs_prev_kv(&self) -> bool {
        self.prev_kv_watchers.load(Ordering::Acquire) > 0
    }

    fn subscribe(&self) -> (broadcast::Receiver<Arc<ChangePage>>, i64) {
        self.gate.subscribe()
    }

    fn adjust_watchers(&self, syncing: isize, synced: isize, prev_kv: isize) {
        adjust_counter(&self.syncing_watchers, syncing, Ordering::Relaxed);
        adjust_counter(&self.synced_watchers, synced, Ordering::Relaxed);
        adjust_counter(&self.prev_kv_watchers, prev_kv, Ordering::Release);
    }

    pub(crate) fn record_snapshot(&self) {
        let (buffer_bytes, buffer_lag) = self.commit_status.metrics_snapshot();
        record_watch_snapshot(WatchSnapshot {
            sessions: self.registry.active_count(),
            syncing: self.syncing_watchers.load(Ordering::Relaxed),
            synced: self.synced_watchers.load(Ordering::Relaxed),
            head: self.head(),
            compact: self.mvcc.cached_compact_revision(),
            buffer_bytes,
            buffer_lag,
            recent_window: self.gate.recent_window(),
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
        self.gate.replay_recent(start, end, filter)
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
            for (ev_idx, pending) in batch.events.iter_mut().enumerate() {
                let event = &mut pending.event;
                event.kv.mod_revision = rev;
                if event.kind == EventType::Put && event.kv.create_revision == 0 {
                    event.kv.create_revision = rev;
                }
                if need_prev_kv && pending.prev_commit != CommitVersion::ZERO {
                    if let Some((cached_rev, cached_val)) = slice_latest.get(&event.kv.key)
                        && *cached_rev == pending.prev_rev
                    {
                        record_watch_cache_lookup(true);
                        event.prev_kv = cached_val.clone();
                    } else if let Some(kv) = self.value_cache.get(&event.kv.key, pending.prev_rev) {
                        record_watch_cache_lookup(true);
                        event.prev_kv = Some(kv);
                    } else {
                        record_watch_cache_lookup(false);
                        missing_locs.push((batch_idx, ev_idx));
                        missing_keys.push((event.kv.key.clone(), pending.prev_commit, rev));
                    }
                }
                let next_val = (event.kind == EventType::Put).then(|| event.kv.clone());
                slice_latest.insert(event.kv.key.clone(), (rev, next_val));
            }
        }

        let compact = if !missing_keys.is_empty() {
            let (compact, resolved) = self.mvcc.resolve_watch_values(&missing_keys).await?;
            for ((batch_idx, ev_idx), prev_kv) in missing_locs.into_iter().zip(resolved) {
                batches[batch_idx].events[ev_idx].event.prev_kv = prev_kv;
            }
            compact
        } else {
            self.mvcc.cached_compact_revision()
        };

        for batch in batches.iter() {
            self.cache_apply(batch.events.iter().map(|pending| &pending.event));
        }
        Ok(compact)
    }

    fn cache_apply<'a>(&self, events: impl Iterator<Item = &'a Event>) {
        for event in events {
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

    pub(crate) fn update_cache_from_page(&self, page: &ChangePage) {
        self.cache_apply(page.events.iter());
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

    pub(crate) fn watcher_counts(&self) -> (usize, usize) {
        (
            self.syncing_watchers.load(Ordering::Relaxed),
            self.synced_watchers.load(Ordering::Relaxed),
        )
    }
}
