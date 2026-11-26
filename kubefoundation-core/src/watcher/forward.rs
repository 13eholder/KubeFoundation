use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;

use super::progress::ProgressTracker;
use super::stream::{StreamCmd, SyncMsg, WatcherEntry, WatcherMode};
use super::sync::sync_task;
use super::{StreamMsg, Watcher};
use crate::Error;
use crate::command::{ChangePage, WatchCreate, WatchFilter};
use crate::metrics::{
    record_watch_events_sent, record_watch_lagged_resync, record_watch_recent_lookup,
    record_watch_session_killed,
};
use crate::util::wait_stop;

const SYNC_QUEUE: usize = 8;

struct StreamState {
    watcher: Arc<Watcher>,
    watchers: HashMap<i64, WatcherEntry>,
    next_watch_id: i64,
    local_head: i64,
}

impl StreamState {
    fn new(watcher: Arc<Watcher>, local_head: i64) -> Self {
        watcher.enter_session();
        Self {
            watcher,
            watchers: HashMap::new(),
            next_watch_id: 0,
            local_head,
        }
    }

    fn insert(&mut self, watch_id: i64, entry: WatcherEntry) {
        let (syncing, synced) = if entry.is_syncing() { (1, 0) } else { (0, 1) };
        self.watcher.adjust_watchers(
            syncing,
            synced,
            isize::from(entry.filter.prev_kv),
            isize::from(entry.progress_notify),
        );
        if let Some(prev) = self.watchers.insert(watch_id, entry) {
            account_removed(&self.watcher, prev);
        }
    }

    fn set_mode(&mut self, watch_id: i64, mode: WatcherMode) {
        let Some(entry) = self.watchers.get_mut(&watch_id) else {
            if let WatcherMode::Syncing(task) = mode {
                task.abort();
            }
            return;
        };
        let prev = std::mem::replace(&mut entry.mode, mode);
        match (prev, &entry.mode) {
            (WatcherMode::Syncing(old), WatcherMode::Synced) => {
                old.abort();
                self.watcher.adjust_watchers(-1, 1, 0, 0);
            }
            (WatcherMode::Synced, WatcherMode::Syncing(_)) => {
                self.watcher.adjust_watchers(1, -1, 0, 0);
            }
            (WatcherMode::Syncing(old), WatcherMode::Syncing(_)) => {
                old.abort();
            }
            (WatcherMode::Synced, WatcherMode::Synced) => {}
        }
    }

    fn remove(&mut self, watch_id: i64) {
        if let Some(entry) = self.watchers.remove(&watch_id) {
            account_removed(&self.watcher, entry);
        }
    }

    fn has_progress_notify(&self) -> bool {
        self.watchers.values().any(|entry| entry.progress_notify)
    }
}

impl Drop for StreamState {
    fn drop(&mut self) {
        for (_, entry) in self.watchers.drain() {
            account_removed(&self.watcher, entry);
        }
        self.watcher.exit_session();
    }
}

fn account_removed(watcher: &Watcher, entry: WatcherEntry) {
    let prev_kv = -isize::from(entry.filter.prev_kv);
    let progress_notify = -isize::from(entry.progress_notify);
    match entry.mode {
        WatcherMode::Syncing(task) => {
            task.abort();
            watcher.adjust_watchers(-1, 0, prev_kv, progress_notify);
        }
        WatcherMode::Synced => {
            watcher.adjust_watchers(0, -1, prev_kv, progress_notify);
        }
    }
}

enum CatchUpOutcome {
    Synced,
    Syncing,
    Canceled,
    Closed,
}

struct CatchUpSpec {
    watch_id: i64,
    min_rev: i64,
    next_rev: i64,
    handoff_head: i64,
    filter: WatchFilter,
    progress_notify: bool,
    cancel_rev: i64,
    existing: bool,
}

struct WatchStreamRunner {
    state: StreamState,
    progress: ProgressTracker,
    cmd_rx: mpsc::Receiver<StreamCmd>,
    out_tx: mpsc::Sender<StreamMsg>,
    sync_tx: mpsc::Sender<SyncMsg>,
    sync_rx: mpsc::Receiver<SyncMsg>,
    sync_tasks: JoinSet<Result<(), Error>>,
    page_rx: broadcast::Receiver<Arc<ChangePage>>,
    stop: watch::Receiver<bool>,
}

impl WatchStreamRunner {
    fn new(
        watcher: Arc<Watcher>,
        cmd_rx: mpsc::Receiver<StreamCmd>,
        out_tx: mpsc::Sender<StreamMsg>,
    ) -> Self {
        let stop = watcher.subscribe_stop();
        let (sync_tx, sync_rx) = mpsc::channel(SYNC_QUEUE);
        let (page_rx, local_head) = watcher.subscribe();
        let progress =
            ProgressTracker::new(Duration::from_millis(watcher.config.progress_interval_ms));
        let state = StreamState::new(watcher, local_head);
        Self {
            state,
            progress,
            cmd_rx,
            out_tx,
            sync_tx,
            sync_rx,
            sync_tasks: JoinSet::new(),
            page_rx,
            stop,
        }
    }

    async fn run(&mut self) -> Result<(), Error> {
        if *self.stop.borrow() {
            return Ok(());
        }
        loop {
            if !self.flush_progress().await? {
                return Ok(());
            }
            let next_periodic = self
                .progress
                .next_periodic_deadline(self.state.has_progress_notify());
            tokio::select! {
                _ = wait_stop(&mut self.stop) => return Ok(()),
                err = next_sync_error(&mut self.sync_tasks) => return Err(err),
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(cmd) => {
                            if !self.handle_cmd(cmd).await? {
                                return Ok(());
                            }
                        }
                        None => return Ok(()),
                    }
                }
                Some(sync_msg) = self.sync_rx.recv() => {
                    if !self.handle_sync(sync_msg).await? {
                        return Ok(());
                    }
                }
                page = self.page_rx.recv() => {
                    match page {
                        Ok(page) => {
                            if !self.handle_page(&page).await? {
                                return Ok(());
                            }
                        }
                        Err(RecvError::Lagged(_)) => {
                            if !self.handle_lagged().await? {
                                return Ok(());
                            }
                        }
                        Err(RecvError::Closed) => return Ok(()),
                    }
                }
                _ = async {
                    if let Some(deadline) = next_periodic {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
    }

    async fn send_out(&mut self, msg: StreamMsg) -> Result<bool, Error> {
        tokio::select! {
            biased;
            _ = wait_stop(&mut self.stop) => Ok(false),
            err = next_sync_error(&mut self.sync_tasks) => Err(err),
            res = self.out_tx.send(msg) => Ok(res.is_ok()),
        }
    }

    async fn flush_progress(&mut self) -> Result<bool, Error> {
        let msgs = self.progress.collect_ready(
            self.state.local_head,
            TokioInstant::now(),
            &self.state.watchers,
        );
        for msg in msgs {
            if !self.send_out(msg).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn handle_cmd(&mut self, cmd: StreamCmd) -> Result<bool, Error> {
        match cmd {
            StreamCmd::Create {
                request,
                current,
                compact,
            } => self.create_watch(request, current, compact).await,
            StreamCmd::Cancel { watch_id } => {
                self.state.remove(watch_id);
                self.send_out(StreamMsg::Canceled {
                    watch_id,
                    revision: self.state.local_head,
                    compact_revision: 0,
                })
                .await
            }
            StreamCmd::Progress { target } => {
                self.progress.request_manual(target);
                Ok(true)
            }
        }
    }

    fn apply_catch_up_state(&mut self, spec: CatchUpSpec, cur_rev: i64, mode: WatcherMode) {
        if spec.existing {
            if let Some(entry) = self.state.watchers.get_mut(&spec.watch_id) {
                entry.cur_rev = match mode {
                    WatcherMode::Synced => entry.cur_rev.max(cur_rev),
                    WatcherMode::Syncing(_) => cur_rev,
                };
            }
            self.state.set_mode(spec.watch_id, mode);
        } else {
            self.state.insert(
                spec.watch_id,
                WatcherEntry {
                    min_rev: spec.min_rev,
                    cur_rev,
                    filter: spec.filter,
                    progress_notify: spec.progress_notify,
                    mode,
                },
            );
        }
    }

    async fn catch_up_or_sync(&mut self, spec: CatchUpSpec) -> Result<CatchUpOutcome, Error> {
        if spec.next_rev > spec.handoff_head {
            let cur_rev = spec.handoff_head;
            self.apply_catch_up_state(spec, cur_rev, WatcherMode::Synced);
            return Ok(CatchUpOutcome::Synced);
        }
        let cached_compact = self.state.watcher.mvcc.cached_compact_revision();
        match self.state.watcher.gate.replay_recent(
            spec.next_rev,
            spec.handoff_head,
            cached_compact,
            &spec.filter,
        ) {
            Some(Err(compact_revision)) => {
                self.state.remove(spec.watch_id);
                if !self
                    .send_out(StreamMsg::Canceled {
                        watch_id: spec.watch_id,
                        revision: spec.cancel_rev.max(spec.handoff_head),
                        compact_revision,
                    })
                    .await?
                {
                    return Ok(CatchUpOutcome::Closed);
                }
                Ok(CatchUpOutcome::Canceled)
            }
            Some(Ok(pages)) => {
                record_watch_recent_lookup(true);
                for page in pages {
                    let events: Vec<_> = page
                        .events
                        .iter()
                        .filter(|event| spec.filter.matches(event, spec.next_rev))
                        .map(|event| spec.filter.project(event))
                        .collect();
                    if !events.is_empty() {
                        let count = events.len();
                        if !self
                            .send_out(StreamMsg::Event {
                                watch_id: spec.watch_id,
                                revision: page.revision,
                                events,
                            })
                            .await?
                        {
                            return Ok(CatchUpOutcome::Closed);
                        }
                        record_watch_events_sent(count);
                    }
                }
                let cur_rev = spec.handoff_head;
                self.apply_catch_up_state(spec, cur_rev, WatcherMode::Synced);
                Ok(CatchUpOutcome::Synced)
            }
            None => {
                record_watch_recent_lookup(false);
                let task = self.sync_tasks.spawn(sync_task(
                    Arc::clone(&self.state.watcher),
                    spec.watch_id,
                    spec.filter.clone(),
                    spec.next_rev,
                    self.sync_tx.clone(),
                ));
                let cur_rev = spec.next_rev - 1;
                self.apply_catch_up_state(spec, cur_rev, WatcherMode::Syncing(task));
                Ok(CatchUpOutcome::Syncing)
            }
        }
    }

    async fn create_watch(
        &mut self,
        request: WatchCreate,
        current: i64,
        compact: i64,
    ) -> Result<bool, Error> {
        let min_rev = if request.start_revision == 0 {
            current + 1
        } else {
            request.start_revision
        };
        let watch_id = self.state.next_watch_id;
        self.state.next_watch_id += 1;
        if !self
            .send_out(StreamMsg::Created {
                watch_id,
                revision: current,
            })
            .await?
        {
            return Ok(false);
        }
        if min_rev < compact {
            return self
                .send_out(StreamMsg::Canceled {
                    watch_id,
                    revision: current,
                    compact_revision: compact,
                })
                .await;
        }
        let outcome = self
            .catch_up_or_sync(CatchUpSpec {
                watch_id,
                min_rev,
                next_rev: min_rev,
                handoff_head: self.state.local_head,
                filter: request.filter,
                progress_notify: request.progress_notify,
                cancel_rev: current,
                existing: false,
            })
            .await?;
        Ok(!matches!(outcome, CatchUpOutcome::Closed))
    }

    async fn handle_sync(&mut self, sync_msg: SyncMsg) -> Result<bool, Error> {
        match sync_msg {
            SyncMsg::Page {
                watch_id,
                revision,
                events,
            } => {
                if !self
                    .state
                    .watchers
                    .get(&watch_id)
                    .is_some_and(WatcherEntry::is_syncing)
                {
                    return Ok(true);
                }
                if !events.is_empty() {
                    let event_count = events.len();
                    if !self
                        .send_out(StreamMsg::Event {
                            watch_id,
                            revision,
                            events,
                        })
                        .await?
                    {
                        return Ok(false);
                    }
                    record_watch_events_sent(event_count);
                }
                if let Some(entry) = self.state.watchers.get_mut(&watch_id)
                    && entry.is_syncing()
                {
                    entry.cur_rev = entry.cur_rev.max(revision);
                }
                Ok(true)
            }
            SyncMsg::Compacted {
                watch_id,
                revision,
                compact_revision,
            } => {
                if !self
                    .state
                    .watchers
                    .get(&watch_id)
                    .is_some_and(WatcherEntry::is_syncing)
                {
                    return Ok(true);
                }
                self.state.remove(watch_id);
                self.send_out(StreamMsg::Canceled {
                    watch_id,
                    revision,
                    compact_revision,
                })
                .await
            }
            SyncMsg::TryHandoff {
                watch_id,
                next_rev,
                reply,
            } => {
                let Some(entry) = self.state.watchers.get_mut(&watch_id) else {
                    let _ = reply.send(None);
                    return Ok(true);
                };
                if !entry.is_syncing() {
                    let _ = reply.send(None);
                    return Ok(true);
                }
                if next_rev <= self.state.local_head {
                    let _ = reply.send(Some(self.state.local_head));
                    return Ok(true);
                }
                entry.cur_rev = entry.cur_rev.max(next_rev - 1);
                let _ = reply.send(None);
                self.state.set_mode(watch_id, WatcherMode::Synced);
                Ok(true)
            }
        }
    }

    async fn handle_page(&mut self, page: &ChangePage) -> Result<bool, Error> {
        self.state.local_head = self.state.local_head.max(page.revision);
        let mut outbound = Vec::new();
        let mut compacted = Vec::new();
        let mut downgrades = Vec::new();
        let mut advanced = Vec::new();

        for (&watch_id, entry) in &self.state.watchers {
            if !entry.is_synced() {
                continue;
            }
            let next_rev = entry.next_rev();
            if next_rev < page.compact_revision {
                compacted.push(watch_id);
                continue;
            }
            if entry.filter.prev_kv && !page.has_prev_kv {
                let has_match = page
                    .events
                    .iter()
                    .any(|event| entry.filter.matches(event, next_rev));
                if has_match {
                    downgrades.push((watch_id, next_rev));
                    continue;
                }
                advanced.push(watch_id);
                continue;
            }
            let matched: Vec<_> = page
                .events
                .iter()
                .filter(|event| entry.filter.matches(event, next_rev))
                .map(|event| entry.filter.project(event))
                .collect();
            if !matched.is_empty() {
                outbound.push((watch_id, matched));
            }
            advanced.push(watch_id);
        }

        for watch_id in compacted {
            self.state.remove(watch_id);
            if !self
                .send_out(StreamMsg::Canceled {
                    watch_id,
                    revision: page.revision,
                    compact_revision: page.compact_revision,
                })
                .await?
            {
                return Ok(false);
            }
        }

        for (watch_id, next_rev) in downgrades {
            if let Some(entry) = self.state.watchers.get_mut(&watch_id)
                && entry.is_synced()
            {
                let task = self.sync_tasks.spawn(sync_task(
                    Arc::clone(&self.state.watcher),
                    watch_id,
                    entry.filter.clone(),
                    next_rev,
                    self.sync_tx.clone(),
                ));
                entry.cur_rev = next_rev - 1;
                self.state.set_mode(watch_id, WatcherMode::Syncing(task));
            }
        }

        for (watch_id, events) in outbound {
            let count = events.len();
            if !self
                .send_out(StreamMsg::Event {
                    watch_id,
                    revision: page.revision,
                    events,
                })
                .await?
            {
                return Ok(false);
            }
            record_watch_events_sent(count);
        }

        for watch_id in advanced {
            if let Some(entry) = self.state.watchers.get_mut(&watch_id)
                && entry.is_synced()
            {
                entry.cur_rev = entry.cur_rev.max(page.revision);
            }
        }
        Ok(true)
    }

    async fn handle_lagged(&mut self) -> Result<bool, Error> {
        let (new_rx, new_head) = self.state.watcher.subscribe();
        self.page_rx = new_rx;
        self.state.local_head = self.state.local_head.max(new_head);
        let handoff_head = self.state.local_head;

        let mut pending = Vec::new();
        for (&watch_id, entry) in &mut self.state.watchers {
            if !entry.is_synced() {
                continue;
            }
            let next_rev = entry.next_rev();
            if next_rev > handoff_head {
                entry.cur_rev = entry.cur_rev.max(handoff_head);
            } else {
                pending.push((
                    watch_id,
                    entry.min_rev,
                    next_rev,
                    entry.filter.clone(),
                    entry.progress_notify,
                ));
            }
        }

        let mut lagged_resync_count = 0usize;
        for (watch_id, min_rev, next_rev, filter, progress_notify) in pending {
            match self
                .catch_up_or_sync(CatchUpSpec {
                    watch_id,
                    min_rev,
                    next_rev,
                    handoff_head,
                    filter,
                    progress_notify,
                    cancel_rev: handoff_head,
                    existing: true,
                })
                .await?
            {
                CatchUpOutcome::Synced | CatchUpOutcome::Canceled => {}
                CatchUpOutcome::Syncing => lagged_resync_count += 1,
                CatchUpOutcome::Closed => {
                    record_watch_lagged_resync(lagged_resync_count);
                    return Ok(false);
                }
            }
        }
        record_watch_lagged_resync(lagged_resync_count);
        Ok(true)
    }
}

pub(super) async fn forward(
    watcher: Arc<Watcher>,
    cmd_rx: mpsc::Receiver<StreamCmd>,
    out_tx: mpsc::Sender<StreamMsg>,
    close_tx: oneshot::Sender<Result<(), Error>>,
) {
    let mut runner = WatchStreamRunner::new(watcher, cmd_rx, out_tx);
    let result = runner.run().await;
    if result.is_err() {
        record_watch_session_killed("sync_error");
    }
    let _ = close_tx.send(result);
}

async fn next_sync_error(sync_tasks: &mut JoinSet<Result<(), Error>>) -> Error {
    loop {
        match sync_tasks.join_next().await {
            Some(Ok(Ok(()))) => {}
            Some(Ok(Err(err))) => return err,
            Some(Err(err)) if err.is_cancelled() => {}
            Some(Err(err)) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Some(Err(err)) => return Error::Internal(format!("watch sync task failed: {err}")),
            None => std::future::pending::<()>().await,
        }
    }
}
