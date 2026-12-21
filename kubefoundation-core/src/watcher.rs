// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Watch publication, shared ring-buffer fanout, progress notifications, and storage catch-up.
//!
//! A serial publisher drains ordered commits from [`CommitTracker`] into [`PageRing`]; each gRPC
//! stream runs a `WatchSession` that consumes live pages by sequence number and falls back to
//! `SUB_CHANGE` replay when lagging behind the ring.

mod background;
mod output;
mod progress;
mod publisher;
mod ring;
mod state;
mod stream;
mod sync;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) use publisher::run as run_publisher;
use ring::PageRing;
use tokio::sync::{Semaphore, watch};

const GLOBAL_SYNC_CONCURRENCY: usize = 32;

use crate::Error;
use crate::command::{Event, WatchCreate};
use crate::commit::CommitTracker;
use crate::config::{WATCH_PAGE_BYTES, WatchConfig};
use crate::metrics::{WatchSnapshot, record_value_cache_bytes, record_watch_snapshot};
use crate::mvcc::Mvcc;

#[derive(Debug)]
pub(crate) enum SessionError<E> {
    Core(Error),
    Inbound(E),
}

pub(crate) enum StreamCmd {
    Create(WatchCreate),
    Cancel(i64),
    Progress,
}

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

/// Shared Watch coordinator owning [`PageRing`], global catch-up concurrency limits, and
/// periodic progress / drain broadcast channels.
pub(crate) struct Watcher {
    mvcc: Arc<Mvcc>,
    commit_tracker: Arc<CommitTracker>,
    stop: watch::Receiver<bool>,
    drain: watch::Receiver<bool>,
    config: WatchConfig,
    ring: PageRing,
    periodic_tx: watch::Sender<(u64, i64)>,
    sync_sem: Arc<Semaphore>,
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
        drain: watch::Receiver<bool>,
        config: WatchConfig,
    ) -> Self {
        Self {
            mvcc,
            commit_tracker,
            stop,
            drain,
            ring: PageRing::new(initial_head, config.recent_bytes),
            periodic_tx: watch::channel((0, initial_head)).0,
            sync_sem: Arc::new(Semaphore::new(GLOBAL_SYNC_CONCURRENCY)),
            config,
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
        self.commit_tracker.request_progress(target);
    }

    pub(crate) fn advance_periodic_progress(&self, target: i64) {
        self.commit_tracker.request_progress(target);
        self.periodic_tx.send_modify(|(seq, rev)| {
            *seq += 1;
            *rev = (*rev).max(target);
        });
    }

    pub(super) fn subscribe_periodic(&self) -> watch::Receiver<(u64, i64)> {
        self.periodic_tx.subscribe()
    }

    pub(super) fn sync_semaphore(&self) -> &Arc<Semaphore> {
        &self.sync_sem
    }

    pub(crate) fn is_draining(&self) -> bool {
        *self.drain.borrow()
    }

    pub(crate) fn subscribe_drain(&self) -> watch::Receiver<bool> {
        self.drain.clone()
    }

    pub(crate) fn subscribe_stop(&self) -> watch::Receiver<bool> {
        self.stop.clone()
    }

    pub(crate) fn head(&self) -> i64 {
        self.ring.head()
    }

    fn ring(&self) -> &PageRing {
        &self.ring
    }

    pub(crate) fn has_progress_notify_watchers(&self) -> bool {
        self.progress_notify_watchers.load(Ordering::Acquire) > 0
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
        let (recent_bytes, recent_window) = self.ring.stats();
        let sync_inflight =
            GLOBAL_SYNC_CONCURRENCY.saturating_sub(self.sync_sem.available_permits());
        record_value_cache_bytes(self.mvcc.value_cache_bytes());
        record_watch_snapshot(WatchSnapshot {
            sessions: self.active_sessions.load(Ordering::Relaxed),
            syncing: self.syncing_watchers.load(Ordering::Relaxed),
            synced: self.synced_watchers.load(Ordering::Relaxed),
            head: self.head(),
            compact: self.mvcc.cached_compact_revision(),
            buffer_bytes,
            buffer_lag,
            recent_bytes,
            recent_window,
            change_log_bytes: self.mvcc.change_log_bytes(),
            sync_inflight,
        });
    }
}

fn adjust_counter(counter: &AtomicUsize, delta: isize, order: Ordering) {
    if delta > 0 {
        counter.fetch_add(delta as usize, order);
    } else if delta < 0 {
        counter.fetch_sub(delta.unsigned_abs(), order);
    }
}
