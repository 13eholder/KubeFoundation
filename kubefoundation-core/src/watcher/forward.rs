use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;

use super::stream::{StreamCmd, SyncMsg, SyncedWatcher, SyncingWatcher, WatcherState};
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
    watchers: HashMap<i64, WatcherState>,
    pending_progress: Option<i64>,
    next_watch_id: i64,
    local_head: i64,
}

impl StreamState {
    fn new(watcher: Arc<Watcher>, local_head: i64) -> Self {
        watcher.enter_session();
        Self {
            watcher,
            watchers: HashMap::new(),
            pending_progress: None,
            next_watch_id: 0,
            local_head,
        }
    }

    fn insert_synced(&mut self, watch_id: i64, synced: SyncedWatcher) {
        self.watcher
            .adjust_watchers(0, 1, isize::from(synced.filter.prev_kv));
        if let Some(prev) = self.watchers.insert(watch_id, WatcherState::Synced(synced)) {
            self.account_removed(prev);
        }
    }

    fn insert_syncing(&mut self, watch_id: i64, syncing: SyncingWatcher) {
        self.watcher
            .adjust_watchers(1, 0, isize::from(syncing.prev_kv));
        if let Some(prev) = self
            .watchers
            .insert(watch_id, WatcherState::Syncing(syncing))
        {
            self.account_removed(prev);
        }
    }

    fn promote_to_synced(&mut self, watch_id: i64, synced: SyncedWatcher) {
        self.watcher.adjust_watchers(-1, 1, 0);
        self.watchers.insert(watch_id, WatcherState::Synced(synced));
    }

    fn downgrade_to_syncing(
        &mut self,
        watch_id: i64,
        next_rev: i64,
        sync_tx: &mpsc::Sender<SyncMsg>,
        sync_tasks: &mut JoinSet<Result<(), Error>>,
    ) {
        let Some(WatcherState::Synced(synced)) = self.watchers.remove(&watch_id) else {
            return;
        };
        let prev_kv = synced.filter.prev_kv;
        let progress_notify = synced.progress_notify;
        let min_rev = synced.min_rev;
        let task = sync_tasks.spawn(sync_task(
            Arc::clone(&self.watcher),
            watch_id,
            synced.filter,
            progress_notify,
            next_rev,
            sync_tx.clone(),
        ));
        self.watcher.adjust_watchers(1, -1, 0);
        self.watchers.insert(
            watch_id,
            WatcherState::Syncing(SyncingWatcher {
                task,
                min_rev,
                cur_rev: next_rev - 1,
                prev_kv,
                progress_notify,
            }),
        );
    }

    fn remove_watcher(&mut self, watch_id: i64) {
        if let Some(entry) = self.watchers.remove(&watch_id) {
            self.account_removed(entry);
        }
    }

    fn account_removed(&self, entry: WatcherState) {
        account_removed(&self.watcher, entry);
    }

    fn take_ready_progress(&mut self) -> Vec<StreamMsg> {
        let Some(target) = self.pending_progress else {
            return Vec::new();
        };
        let iter = self
            .watchers
            .iter()
            .map(|(&id, w)| (id, w.min_rev(), w.cur_rev()));
        let Some(msgs) = take_ready_progress_from(target, iter) else {
            return Vec::new();
        };
        self.pending_progress = None;
        msgs
    }

    fn has_progress_notify(&self) -> bool {
        self.watchers.values().any(WatcherState::progress_notify)
    }

    fn collect_progress(
        &mut self,
        last_sweep: &mut TokioInstant,
        progress_interval: Duration,
    ) -> Vec<StreamMsg> {
        let mut msgs = self.take_ready_progress();
        if last_sweep.elapsed() >= progress_interval {
            *last_sweep = TokioInstant::now();
            for (&watch_id, entry) in &self.watchers {
                if entry.progress_notify()
                    && entry.cur_rev() >= self.local_head
                    && entry.cur_rev().saturating_add(1) >= entry.min_rev()
                {
                    msgs.push(StreamMsg::Progress {
                        watch_id,
                        revision: entry.cur_rev(),
                    });
                }
            }
        }
        msgs
    }

    fn has_ready_progress_notify(&self) -> bool {
        self.watchers.values().any(|entry| {
            entry.progress_notify()
                && entry.cur_rev() >= self.local_head
                && entry.cur_rev().saturating_add(1) >= entry.min_rev()
        })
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

fn account_removed(watcher: &Watcher, entry: WatcherState) {
    match entry {
        WatcherState::Syncing(syncing) => {
            syncing.task.abort();
            watcher.adjust_watchers(-1, 0, -isize::from(syncing.prev_kv));
        }
        WatcherState::Synced(synced) => {
            watcher.adjust_watchers(0, -1, -isize::from(synced.filter.prev_kv));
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
}

struct WatchStreamRunner {
    state: StreamState,
    cmd_rx: mpsc::Receiver<StreamCmd>,
    out_tx: mpsc::Sender<StreamMsg>,
    sync_tx: mpsc::Sender<SyncMsg>,
    sync_rx: mpsc::Receiver<SyncMsg>,
    sync_tasks: JoinSet<Result<(), Error>>,
    page_rx: broadcast::Receiver<Arc<ChangePage>>,
    stop: watch::Receiver<bool>,
    progress_interval: Duration,
    last_sweep: TokioInstant,
    sweep_target: Option<i64>,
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
        let progress_interval = Duration::from_millis(watcher.config.progress_interval_ms);
        let state = StreamState::new(watcher, local_head);
        Self {
            state,
            cmd_rx,
            out_tx,
            sync_tx,
            sync_rx,
            sync_tasks: JoinSet::new(),
            page_rx,
            stop,
            progress_interval,
            last_sweep: TokioInstant::now(),
            sweep_target: None,
        }
    }

    async fn run(&mut self) -> Result<(), Error> {
        if *self.stop.borrow() {
            return Ok(());
        }
        loop {
            if self.sweep_target.is_none() && !self.flush_progress().await? {
                return Ok(());
            }
            let next_sweep = (self.state.has_progress_notify() && self.sweep_target.is_none())
                .then_some(self.last_sweep + self.progress_interval);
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
                            let page_rev = page.revision;
                            if !self.handle_page(&page).await? {
                                return Ok(());
                            }
                            if self.sweep_target.is_some_and(|target| page_rev >= target) {
                                self.sweep_target = None;
                            }
                        }
                        Err(RecvError::Lagged(_)) => {
                            self.sweep_target = None;
                            if !self.handle_lagged().await? {
                                return Ok(());
                            }
                        }
                        Err(RecvError::Closed) => return Ok(()),
                    }
                }
                _ = async {
                    if let Some(deadline) = next_sweep {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    if !self.state.has_ready_progress_notify() {
                        let rev = tokio::select! {
                            biased;
                            _ = wait_stop(&mut self.stop) => return Ok(()),
                            err = next_sync_error(&mut self.sync_tasks) => return Err(err),
                            rev = self.state.watcher.mvcc.current_revision() => rev,
                        };
                        match rev {
                            Ok(target) if target > self.state.local_head => {
                                self.state.watcher.request_progress(target);
                                self.sweep_target = Some(target);
                            }
                            Ok(_) => {
                                self.last_sweep = TokioInstant::now();
                            }
                            Err(err) if err.is_transient() => {
                                self.last_sweep = TokioInstant::now();
                            }
                            Err(err) => return Err(err),
                        }
                    }
                }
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
        let msgs = self
            .state
            .collect_progress(&mut self.last_sweep, self.progress_interval);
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
                self.state.remove_watcher(watch_id);
                self.send_out(StreamMsg::Canceled {
                    watch_id,
                    revision: self.state.local_head,
                    compact_revision: 0,
                })
                .await
            }
            StreamCmd::Progress { target } => {
                self.state.pending_progress = Some(
                    self.state
                        .pending_progress
                        .map_or(target, |prev| prev.max(target)),
                );
                Ok(true)
            }
        }
    }

    async fn catch_up_or_sync(&mut self, spec: CatchUpSpec) -> Result<CatchUpOutcome, Error> {
        if spec.next_rev > spec.handoff_head {
            self.state.insert_synced(
                spec.watch_id,
                SyncedWatcher {
                    min_rev: spec.min_rev,
                    handoff_rev: spec.next_rev - 1,
                    cur_rev: spec.handoff_head,
                    filter: spec.filter,
                    progress_notify: spec.progress_notify,
                },
            );
            return Ok(CatchUpOutcome::Synced);
        }
        match self
            .state
            .watcher
            .replay_recent(spec.next_rev, spec.handoff_head, &spec.filter)
        {
            Some(Err(compact_revision)) => {
                self.state.remove_watcher(spec.watch_id);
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
                self.state.insert_synced(
                    spec.watch_id,
                    SyncedWatcher {
                        min_rev: spec.min_rev,
                        handoff_rev: spec.handoff_head,
                        cur_rev: spec.handoff_head,
                        filter: spec.filter,
                        progress_notify: spec.progress_notify,
                    },
                );
                Ok(CatchUpOutcome::Synced)
            }
            None => {
                record_watch_recent_lookup(false);
                let prev_kv = spec.filter.prev_kv;
                let progress_notify = spec.progress_notify;
                let task = self.sync_tasks.spawn(sync_task(
                    Arc::clone(&self.state.watcher),
                    spec.watch_id,
                    spec.filter,
                    progress_notify,
                    spec.next_rev,
                    self.sync_tx.clone(),
                ));
                self.state.insert_syncing(
                    spec.watch_id,
                    SyncingWatcher {
                        task,
                        min_rev: spec.min_rev,
                        cur_rev: spec.next_rev - 1,
                        prev_kv,
                        progress_notify,
                    },
                );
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
                if !matches!(
                    self.state.watchers.get(&watch_id),
                    Some(WatcherState::Syncing(_))
                ) {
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
                if let Some(WatcherState::Syncing(syncing)) = self.state.watchers.get_mut(&watch_id)
                {
                    syncing.cur_rev = revision;
                }
                Ok(true)
            }
            SyncMsg::Compacted {
                watch_id,
                revision,
                compact_revision,
            } => {
                if !matches!(
                    self.state.watchers.get(&watch_id),
                    Some(WatcherState::Syncing(_))
                ) {
                    return Ok(true);
                }
                self.state.remove_watcher(watch_id);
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
                filter,
                progress_notify,
                reply,
            } => {
                let Some(WatcherState::Syncing(syncing)) = self.state.watchers.get(&watch_id)
                else {
                    let _ = reply.send(None);
                    return Ok(true);
                };
                if next_rev <= self.state.local_head {
                    let _ = reply.send(Some(self.state.local_head));
                    return Ok(true);
                }
                let min_rev = syncing.min_rev;
                self.state.promote_to_synced(
                    watch_id,
                    SyncedWatcher {
                        min_rev,
                        handoff_rev: next_rev - 1,
                        cur_rev: next_rev - 1,
                        filter,
                        progress_notify,
                    },
                );
                let _ = reply.send(None);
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
            let WatcherState::Synced(synced) = entry else {
                continue;
            };
            let next_rev = synced.cur_rev.saturating_add(1).max(synced.min_rev);
            if next_rev < page.compact_revision {
                compacted.push(watch_id);
                continue;
            }
            if synced.filter.prev_kv && !page.has_prev_kv {
                let has_match = page
                    .events
                    .iter()
                    .any(|event| synced.filter.matches(event, synced.handoff_rev + 1));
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
                .filter(|event| synced.filter.matches(event, synced.handoff_rev + 1))
                .map(|event| synced.filter.project(event))
                .collect();
            if !matched.is_empty() {
                outbound.push((watch_id, matched));
            }
            advanced.push(watch_id);
        }

        for watch_id in compacted {
            self.state.remove_watcher(watch_id);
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
            self.state.downgrade_to_syncing(
                watch_id,
                next_rev,
                &self.sync_tx,
                &mut self.sync_tasks,
            );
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
            if let Some(WatcherState::Synced(synced)) = self.state.watchers.get_mut(&watch_id) {
                synced.cur_rev = synced.cur_rev.max(page.revision);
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
            let WatcherState::Synced(synced) = entry else {
                continue;
            };
            let next_rev = synced.cur_rev.saturating_add(1).max(synced.min_rev);
            if next_rev > handoff_head {
                synced.cur_rev = synced.cur_rev.max(handoff_head);
            } else {
                pending.push((
                    watch_id,
                    synced.min_rev,
                    next_rev,
                    synced.filter.clone(),
                    synced.progress_notify,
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

fn take_ready_progress_from(
    target: i64,
    watchers: impl Iterator<Item = (i64, i64, i64)> + Clone,
) -> Option<Vec<StreamMsg>> {
    if !watchers
        .clone()
        .all(|(_, min_rev, cur_rev)| cur_rev >= target || min_rev > target.saturating_add(1))
    {
        return None;
    }
    Some(collect_ready_progress_msgs(target, watchers))
}

fn collect_ready_progress_msgs(
    target: i64,
    watchers: impl Iterator<Item = (i64, i64, i64)>,
) -> Vec<StreamMsg> {
    let mut non_future = Vec::new();
    let mut any_future = false;
    let mut first_cur: Option<i64> = None;
    let mut same_cur = true;

    for (watch_id, min_rev, cur_rev) in watchers {
        if min_rev > target.saturating_add(1) {
            any_future = true;
            same_cur = false;
            continue;
        }
        match first_cur {
            None => first_cur = Some(cur_rev),
            Some(first) if first != cur_rev => same_cur = false,
            _ => {}
        }
        non_future.push((watch_id, cur_rev));
    }

    if non_future.is_empty() && !any_future {
        return vec![StreamMsg::Progress {
            watch_id: -1,
            revision: target,
        }];
    }
    if !any_future
        && same_cur
        && let Some(common) = first_cur
    {
        return vec![StreamMsg::Progress {
            watch_id: -1,
            revision: common,
        }];
    }
    non_future.sort_unstable_by_key(|(watch_id, _)| *watch_id);
    non_future
        .into_iter()
        .map(|(watch_id, revision)| StreamMsg::Progress { watch_id, revision })
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/watch_progress.rs"]
mod tests;
