use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;

use super::session::{SessionCmd, SyncMsg, SyncedWatcher, SyncingWatcher, WatcherState};
use super::sync::sync_task;
use super::{StreamMsg, Watcher};
use crate::Error;
use crate::command::{ChangePage, WatchCreate};
use crate::metrics::{
    record_watch_events_sent, record_watch_lagged_resync, record_watch_recent_lookup,
    record_watch_session_killed,
};
use crate::util::wait_stop;

const SYNC_QUEUE: usize = 8;

struct SessionState {
    watcher: Arc<Watcher>,
    watchers: HashMap<i64, WatcherState>,
    pending_progress: Option<i64>,
    next_watch_id: i64,
    local_head: i64,
}

impl SessionState {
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
    ) -> bool {
        let Some(WatcherState::Synced(synced)) = self.watchers.remove(&watch_id) else {
            return false;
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
        true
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

impl Drop for SessionState {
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

pub(super) async fn forward(
    watcher: Arc<Watcher>,
    cmd_rx: mpsc::Receiver<SessionCmd>,
    out_tx: mpsc::Sender<StreamMsg>,
    close_tx: oneshot::Sender<Result<(), Error>>,
) {
    let result = run_forward(watcher, cmd_rx, out_tx).await;
    if result.is_err() {
        record_watch_session_killed("sync_error");
    }
    let _ = close_tx.send(result);
}

async fn run_forward(
    watcher: Arc<Watcher>,
    mut cmd_rx: mpsc::Receiver<SessionCmd>,
    out_tx: mpsc::Sender<StreamMsg>,
) -> Result<(), Error> {
    let mut stop = watcher.subscribe_stop();
    if *stop.borrow() {
        return Ok(());
    }
    let (sync_tx, mut sync_rx) = mpsc::channel(SYNC_QUEUE);
    let mut sync_tasks = JoinSet::new();
    let (mut page_rx, local_head) = watcher.subscribe();
    let mut state = SessionState::new(Arc::clone(&watcher), local_head);
    let progress_interval = Duration::from_millis(watcher.config.progress_interval_ms);
    let mut last_sweep = TokioInstant::now();
    let mut sweep_target: Option<i64> = None;

    loop {
        if sweep_target.is_none()
            && !flush_progress(
                &mut state,
                &out_tx,
                &mut sync_tasks,
                &mut stop,
                &mut last_sweep,
                progress_interval,
            )
            .await?
        {
            return Ok(());
        }
        let next_sweep = (state.has_progress_notify() && sweep_target.is_none())
            .then_some(last_sweep + progress_interval);
        tokio::select! {
            _ = wait_stop(&mut stop) => return Ok(()),
            err = next_sync_error(&mut sync_tasks) => return Err(err),
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(cmd) => {
                        if !handle_cmd(
                            &mut state,
                            cmd,
                            &out_tx,
                            &sync_tx,
                            &mut sync_tasks,
                            &mut stop,
                        )
                        .await?
                        {
                            return Ok(());
                        }
                    }
                    None => return Ok(()),
                }
            }
            Some(sync_msg) = sync_rx.recv() => {
                if !handle_sync(&mut state, sync_msg, &out_tx, &mut sync_tasks, &mut stop).await? {
                    return Ok(());
                }
            }
            page = page_rx.recv() => {
                match page {
                    Ok(page) => {
                        let page_rev = page.revision;
                        if !handle_page(
                            &mut state,
                            &page,
                            &out_tx,
                            &sync_tx,
                            &mut sync_tasks,
                            &mut stop,
                        )
                        .await?
                        {
                            return Ok(());
                        }
                        if sweep_target.is_some_and(|target| page_rev >= target) {
                            sweep_target = None;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        sweep_target = None;
                        handle_lagged(&mut state, &mut page_rx, &sync_tx, &mut sync_tasks);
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
                if !state.has_ready_progress_notify() {
                    let refreshed = tokio::select! {
                        biased;
                        _ = wait_stop(&mut stop) => return Ok(()),
                        err = next_sync_error(&mut sync_tasks) => return Err(err),
                        rev = state.watcher.mvcc.current_revision() => {
                            rev.ok().filter(|&target| target > state.local_head)
                        }
                    };
                    if let Some(target) = refreshed {
                        state.watcher.request_progress(target);
                        sweep_target = Some(target);
                    } else {
                        last_sweep = TokioInstant::now();
                    }
                }
            }
        }
    }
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

async fn send_out(
    out_tx: &mpsc::Sender<StreamMsg>,
    msg: StreamMsg,
    sync_tasks: &mut JoinSet<Result<(), Error>>,
    stop: &mut watch::Receiver<bool>,
) -> Result<bool, Error> {
    tokio::select! {
        biased;
        _ = wait_stop(stop) => Ok(false),
        err = next_sync_error(sync_tasks) => Err(err),
        res = out_tx.send(msg) => Ok(res.is_ok()),
    }
}

async fn flush_progress(
    state: &mut SessionState,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tasks: &mut JoinSet<Result<(), Error>>,
    stop: &mut watch::Receiver<bool>,
    last_sweep: &mut TokioInstant,
    progress_interval: Duration,
) -> Result<bool, Error> {
    let msgs = state.collect_progress(last_sweep, progress_interval);
    for msg in msgs {
        if !send_out(out_tx, msg, sync_tasks, stop).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn handle_cmd(
    state: &mut SessionState,
    cmd: SessionCmd,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tx: &mpsc::Sender<SyncMsg>,
    sync_tasks: &mut JoinSet<Result<(), Error>>,
    stop: &mut watch::Receiver<bool>,
) -> Result<bool, Error> {
    match cmd {
        SessionCmd::Create {
            request,
            current,
            compact,
        } => {
            create_watch(
                state, request, current, compact, out_tx, sync_tx, sync_tasks, stop,
            )
            .await
        }
        SessionCmd::Cancel { watch_id } => {
            state.remove_watcher(watch_id);
            send_out(
                out_tx,
                StreamMsg::Canceled {
                    watch_id,
                    revision: state.local_head,
                    compact_revision: 0,
                },
                sync_tasks,
                stop,
            )
            .await
        }
        SessionCmd::Progress { target } => {
            state.pending_progress = Some(
                state
                    .pending_progress
                    .map_or(target, |prev| prev.max(target)),
            );
            Ok(true)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn create_watch(
    state: &mut SessionState,
    request: WatchCreate,
    current: i64,
    compact: i64,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tx: &mpsc::Sender<SyncMsg>,
    sync_tasks: &mut JoinSet<Result<(), Error>>,
    stop: &mut watch::Receiver<bool>,
) -> Result<bool, Error> {
    let min_rev = if request.start_revision == 0 {
        current + 1
    } else {
        request.start_revision
    };
    let watch_id = state.next_watch_id;
    state.next_watch_id += 1;
    if !send_out(
        out_tx,
        StreamMsg::Created {
            watch_id,
            revision: current,
        },
        sync_tasks,
        stop,
    )
    .await?
    {
        return Ok(false);
    }
    if min_rev < compact {
        return send_out(
            out_tx,
            StreamMsg::Canceled {
                watch_id,
                revision: current,
                compact_revision: compact,
            },
            sync_tasks,
            stop,
        )
        .await;
    }
    if min_rev > state.local_head {
        state.insert_synced(
            watch_id,
            SyncedWatcher {
                min_rev,
                handoff_rev: min_rev - 1,
                cur_rev: state.local_head,
                filter: request.filter,
                progress_notify: request.progress_notify,
            },
        );
        return Ok(true);
    }
    match state
        .watcher
        .replay_recent(min_rev, state.local_head, &request.filter)
    {
        Some(Err(compact_revision)) => {
            send_out(
                out_tx,
                StreamMsg::Canceled {
                    watch_id,
                    revision: current.max(state.local_head),
                    compact_revision,
                },
                sync_tasks,
                stop,
            )
            .await
        }
        Some(Ok(pages)) => {
            record_watch_recent_lookup(true);
            for page in pages {
                let events: Vec<_> = page
                    .events
                    .iter()
                    .filter(|event| request.filter.matches(event, min_rev))
                    .map(|event| request.filter.project(event))
                    .collect();
                if !events.is_empty() {
                    let count = events.len();
                    if !send_out(
                        out_tx,
                        StreamMsg::Event {
                            watch_id,
                            revision: page.revision,
                            events,
                        },
                        sync_tasks,
                        stop,
                    )
                    .await?
                    {
                        return Ok(false);
                    }
                    record_watch_events_sent(count);
                }
            }
            state.insert_synced(
                watch_id,
                SyncedWatcher {
                    min_rev,
                    handoff_rev: state.local_head,
                    cur_rev: state.local_head,
                    filter: request.filter,
                    progress_notify: request.progress_notify,
                },
            );
            Ok(true)
        }
        None => {
            record_watch_recent_lookup(false);
            let prev_kv = request.filter.prev_kv;
            let progress_notify = request.progress_notify;
            let task = sync_tasks.spawn(sync_task(
                Arc::clone(&state.watcher),
                watch_id,
                request.filter,
                progress_notify,
                min_rev,
                sync_tx.clone(),
            ));
            state.insert_syncing(
                watch_id,
                SyncingWatcher {
                    task,
                    min_rev,
                    cur_rev: min_rev - 1,
                    prev_kv,
                    progress_notify,
                },
            );
            Ok(true)
        }
    }
}

async fn handle_sync(
    state: &mut SessionState,
    sync_msg: SyncMsg,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tasks: &mut JoinSet<Result<(), Error>>,
    stop: &mut watch::Receiver<bool>,
) -> Result<bool, Error> {
    match sync_msg {
        SyncMsg::Page {
            watch_id,
            revision,
            events,
        } => {
            if !matches!(
                state.watchers.get(&watch_id),
                Some(WatcherState::Syncing(_))
            ) {
                return Ok(true);
            }
            if !events.is_empty() {
                let event_count = events.len();
                if !send_out(
                    out_tx,
                    StreamMsg::Event {
                        watch_id,
                        revision,
                        events,
                    },
                    sync_tasks,
                    stop,
                )
                .await?
                {
                    return Ok(false);
                }
                record_watch_events_sent(event_count);
            }
            if let Some(WatcherState::Syncing(syncing)) = state.watchers.get_mut(&watch_id) {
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
                state.watchers.get(&watch_id),
                Some(WatcherState::Syncing(_))
            ) {
                return Ok(true);
            }
            state.remove_watcher(watch_id);
            send_out(
                out_tx,
                StreamMsg::Canceled {
                    watch_id,
                    revision,
                    compact_revision,
                },
                sync_tasks,
                stop,
            )
            .await
        }
        SyncMsg::TryHandoff {
            watch_id,
            next_rev,
            filter,
            progress_notify,
            reply,
        } => {
            let Some(WatcherState::Syncing(syncing)) = state.watchers.get(&watch_id) else {
                let _ = reply.send(None);
                return Ok(true);
            };
            if next_rev <= state.local_head {
                let _ = reply.send(Some(state.local_head));
                return Ok(true);
            }
            let min_rev = syncing.min_rev;
            state.promote_to_synced(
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

async fn handle_page(
    state: &mut SessionState,
    page: &ChangePage,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tx: &mpsc::Sender<SyncMsg>,
    sync_tasks: &mut JoinSet<Result<(), Error>>,
    stop: &mut watch::Receiver<bool>,
) -> Result<bool, Error> {
    state.local_head = state.local_head.max(page.revision);
    let mut outbound = Vec::new();
    let mut compacted = Vec::new();
    let mut downgrades = Vec::new();
    let mut advanced = Vec::new();

    for (&watch_id, entry) in &state.watchers {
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
        state.remove_watcher(watch_id);
        if !send_out(
            out_tx,
            StreamMsg::Canceled {
                watch_id,
                revision: page.revision,
                compact_revision: page.compact_revision,
            },
            sync_tasks,
            stop,
        )
        .await?
        {
            return Ok(false);
        }
    }

    for (watch_id, next_rev) in downgrades {
        state.downgrade_to_syncing(watch_id, next_rev, sync_tx, sync_tasks);
    }

    for (watch_id, events) in outbound {
        let count = events.len();
        if !send_out(
            out_tx,
            StreamMsg::Event {
                watch_id,
                revision: page.revision,
                events,
            },
            sync_tasks,
            stop,
        )
        .await?
        {
            return Ok(false);
        }
        record_watch_events_sent(count);
    }

    for watch_id in advanced {
        if let Some(WatcherState::Synced(synced)) = state.watchers.get_mut(&watch_id) {
            synced.cur_rev = synced.cur_rev.max(page.revision);
        }
    }
    Ok(true)
}

fn handle_lagged(
    state: &mut SessionState,
    page_rx: &mut broadcast::Receiver<Arc<ChangePage>>,
    sync_tx: &mpsc::Sender<SyncMsg>,
    sync_tasks: &mut JoinSet<Result<(), Error>>,
) {
    let (new_rx, new_head) = state.watcher.subscribe();
    *page_rx = new_rx;
    state.local_head = state.local_head.max(new_head);

    let mut downgrades = Vec::new();
    for (&watch_id, entry) in &mut state.watchers {
        let WatcherState::Synced(synced) = entry else {
            continue;
        };
        let next_rev = synced.cur_rev.saturating_add(1).max(synced.min_rev);
        if next_rev <= state.local_head {
            downgrades.push((watch_id, next_rev));
        } else {
            synced.cur_rev = synced.cur_rev.max(state.local_head);
        }
    }
    let mut count = 0;
    for (watch_id, next_rev) in downgrades {
        if state.downgrade_to_syncing(watch_id, next_rev, sync_tx, sync_tasks) {
            count += 1;
        }
    }
    record_watch_lagged_resync(count);
}

#[cfg(test)]
#[path = "../../tests/unit/watch_progress.rs"]
mod tests;
