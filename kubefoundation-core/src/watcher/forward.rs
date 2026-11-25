use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc};
use tokio::time::Instant as TokioInstant;

use super::session::{Handle, SessionCmd, SyncMsg, Synced, Syncing};
use super::sync::sync_task;
use super::{StreamMsg, Watcher};
use crate::command::ChangePage;
use crate::metrics::{
    record_watch_events_sent, record_watch_lagged_resync, record_watch_recent_lookup,
};

const SYNC_QUEUE: usize = 8;

struct SessionState {
    watcher: Arc<Watcher>,
    session_id: u64,
    handles: HashMap<i64, Handle>,
    pending_progress: Option<i64>,
    next_watch_id: i64,
    local_head: i64,
}

impl SessionState {
    fn new(watcher: Arc<Watcher>, session_id: u64, local_head: i64) -> Self {
        Self {
            watcher,
            session_id,
            handles: HashMap::new(),
            pending_progress: None,
            next_watch_id: 0,
            local_head,
        }
    }

    fn insert_synced(&mut self, watch_id: i64, synced: Synced) {
        self.watcher.add_synced(synced.filter.prev_kv);
        if let Some(prev) = self.handles.insert(watch_id, Handle::Synced(synced)) {
            self.account_removed(prev);
        }
    }

    fn insert_syncing(&mut self, watch_id: i64, syncing: Syncing) {
        self.watcher.add_syncing(syncing.prev_kv);
        if let Some(prev) = self.handles.insert(watch_id, Handle::Syncing(syncing)) {
            self.account_removed(prev);
        }
    }

    fn promote_to_synced(&mut self, watch_id: i64, synced: Synced) {
        self.watcher.promote_to_synced();
        self.handles.insert(watch_id, Handle::Synced(synced));
    }

    fn downgrade_to_syncing(
        &mut self,
        watch_id: i64,
        next: i64,
        sync_tx: &mpsc::Sender<SyncMsg>,
    ) -> bool {
        let Some(Handle::Synced(synced)) = self.handles.remove(&watch_id) else {
            return false;
        };
        let prev_kv = synced.filter.prev_kv;
        let progress_notify = synced.progress_notify;
        let start = synced.start;
        let task = tokio::spawn(sync_task(
            Arc::clone(&self.watcher),
            self.session_id,
            watch_id,
            synced.filter,
            progress_notify,
            next,
            sync_tx.clone(),
        ));
        self.watcher.downgrade_to_syncing();
        self.handles.insert(
            watch_id,
            Handle::Syncing(Syncing {
                task: task.abort_handle(),
                start,
                delivered: next - 1,
                prev_kv,
                progress_notify,
            }),
        );
        true
    }

    fn remove_handle(&mut self, watch_id: i64) {
        if let Some(handle) = self.handles.remove(&watch_id) {
            self.account_removed(handle);
        }
    }

    fn account_removed(&self, handle: Handle) {
        account_removed(&self.watcher, handle);
    }

    fn take_ready_progress(&mut self) -> Vec<StreamMsg> {
        let Some(target) = self.pending_progress else {
            return Vec::new();
        };
        let iter = self
            .handles
            .iter()
            .map(|(&id, h)| (id, h.start(), h.delivered()));
        let Some(msgs) = take_ready_progress_from(target, iter) else {
            return Vec::new();
        };
        self.pending_progress = None;
        msgs
    }

    fn has_progress_notify(&self) -> bool {
        self.handles.values().any(Handle::progress_notify)
    }

    fn collect_progress(
        &mut self,
        last_sweep: &mut TokioInstant,
        progress_interval: Duration,
    ) -> Vec<StreamMsg> {
        let mut msgs = self.take_ready_progress();
        if last_sweep.elapsed() >= progress_interval {
            *last_sweep = TokioInstant::now();
            for (&watch_id, handle) in &self.handles {
                if handle.progress_notify()
                    && handle.delivered() >= self.local_head
                    && handle.delivered().saturating_add(1) >= handle.start()
                {
                    msgs.push(StreamMsg::Progress {
                        id: watch_id,
                        revision: handle.delivered(),
                    });
                }
            }
        }
        msgs
    }

    fn has_ready_progress_notify(&self) -> bool {
        self.handles.values().any(|handle| {
            handle.progress_notify()
                && handle.delivered() >= self.local_head
                && handle.delivered().saturating_add(1) >= handle.start()
        })
    }
}

impl Drop for SessionState {
    fn drop(&mut self) {
        for (_, handle) in self.handles.drain() {
            account_removed(&self.watcher, handle);
        }
        self.watcher.detach_session(self.session_id);
    }
}

fn account_removed(watcher: &Watcher, handle: Handle) {
    match handle {
        Handle::Syncing(syncing) => {
            syncing.task.abort();
            watcher.sub_syncing(syncing.prev_kv);
        }
        Handle::Synced(synced) => {
            watcher.sub_synced(synced.filter.prev_kv);
        }
    }
}

pub(super) async fn forward(
    watcher: Arc<Watcher>,
    session_id: u64,
    mut cmd_rx: mpsc::Receiver<SessionCmd>,
    out_tx: mpsc::Sender<StreamMsg>,
) {
    let (sync_tx, mut sync_rx) = mpsc::channel(SYNC_QUEUE);
    let (mut page_rx, local_head) = watcher.subscribe();
    let mut state = SessionState::new(Arc::clone(&watcher), session_id, local_head);
    let progress_interval = Duration::from_millis(watcher.config.progress_interval_ms);
    let mut last_sweep = TokioInstant::now();
    let mut sweep_target: Option<i64> = None;

    loop {
        if sweep_target.is_none()
            && !flush_progress(&mut state, &out_tx, &mut last_sweep, progress_interval).await
        {
            return;
        }
        let next_sweep = (state.has_progress_notify() && sweep_target.is_none())
            .then_some(last_sweep + progress_interval);
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(cmd) => {
                        if !handle_cmd(&mut state, cmd, &out_tx, &sync_tx).await {
                            return;
                        }
                    }
                    None => {
                        state.watcher.close_session(session_id);
                        return;
                    }
                }
            }
            Some(sync_msg) = sync_rx.recv() => {
                if !handle_sync(&mut state, sync_msg, &out_tx).await {
                    return;
                }
            }
            page = page_rx.recv() => {
                match page {
                    Ok(page) => {
                        let page_rev = page.revision;
                        if !handle_page(&mut state, &page, &out_tx, &sync_tx).await {
                            return;
                        }
                        if sweep_target.is_some_and(|target| page_rev >= target) {
                            sweep_target = None;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        sweep_target = None;
                        handle_lagged(&mut state, &mut page_rx, &sync_tx);
                    }
                    Err(RecvError::Closed) => return,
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
                    let refreshed = state
                        .watcher
                        .mvcc
                        .current_revision()
                        .await
                        .ok()
                        .filter(|&target| target > state.local_head);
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

fn take_ready_progress_from(
    target: i64,
    handles: impl Iterator<Item = (i64, i64, i64)> + Clone,
) -> Option<Vec<StreamMsg>> {
    if !handles
        .clone()
        .all(|(_, start, delivered)| delivered >= target || start > target.saturating_add(1))
    {
        return None;
    }
    Some(collect_ready_progress_msgs(target, handles))
}

fn collect_ready_progress_msgs(
    target: i64,
    handles: impl Iterator<Item = (i64, i64, i64)>,
) -> Vec<StreamMsg> {
    let mut non_future = Vec::new();
    let mut any_future = false;
    let mut first_delivered: Option<i64> = None;
    let mut same_delivered = true;

    for (id, start, delivered) in handles {
        if start > target.saturating_add(1) {
            any_future = true;
            same_delivered = false;
            continue;
        }
        match first_delivered {
            None => first_delivered = Some(delivered),
            Some(first) if first != delivered => same_delivered = false,
            _ => {}
        }
        non_future.push((id, delivered));
    }

    if non_future.is_empty() && !any_future {
        return vec![StreamMsg::Progress {
            id: -1,
            revision: target,
        }];
    }
    if !any_future
        && same_delivered
        && let Some(common) = first_delivered
    {
        return vec![StreamMsg::Progress {
            id: -1,
            revision: common,
        }];
    }
    non_future.sort_unstable_by_key(|(id, _)| *id);
    non_future
        .into_iter()
        .map(|(id, revision)| StreamMsg::Progress { id, revision })
        .collect()
}

async fn send_out(state: &SessionState, out_tx: &mpsc::Sender<StreamMsg>, msg: StreamMsg) -> bool {
    if out_tx.send(msg).await.is_err() {
        state.watcher.detach_session(state.session_id);
        return false;
    }
    true
}

async fn flush_progress(
    state: &mut SessionState,
    out_tx: &mpsc::Sender<StreamMsg>,
    last_sweep: &mut TokioInstant,
    progress_interval: Duration,
) -> bool {
    let msgs = state.collect_progress(last_sweep, progress_interval);
    for msg in msgs {
        if !send_out(state, out_tx, msg).await {
            return false;
        }
    }
    true
}

async fn handle_cmd(
    state: &mut SessionState,
    cmd: SessionCmd,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tx: &mpsc::Sender<SyncMsg>,
) -> bool {
    match cmd {
        SessionCmd::Create {
            request,
            current,
            compact,
        } => {
            let start = if request.start_revision == 0 {
                current + 1
            } else {
                request.start_revision
            };
            let watch_id = state.next_watch_id;
            state.next_watch_id += 1;
            if !send_out(
                state,
                out_tx,
                StreamMsg::Created {
                    id: watch_id,
                    revision: current,
                },
            )
            .await
            {
                return false;
            }
            if start < compact {
                return send_out(
                    state,
                    out_tx,
                    StreamMsg::Canceled {
                        id: watch_id,
                        revision: current,
                        compact_revision: compact,
                    },
                )
                .await;
            }
            if start > state.local_head {
                state.insert_synced(
                    watch_id,
                    Synced {
                        start,
                        replayed: start - 1,
                        delivered: state.local_head,
                        filter: request.filter,
                        progress_notify: request.progress_notify,
                    },
                );
            } else {
                match state
                    .watcher
                    .replay_recent(start, state.local_head, &request.filter)
                {
                    Some(Err(compact_revision)) => {
                        return send_out(
                            state,
                            out_tx,
                            StreamMsg::Canceled {
                                id: watch_id,
                                revision: current.max(state.local_head),
                                compact_revision,
                            },
                        )
                        .await;
                    }
                    Some(Ok(pages)) => {
                        record_watch_recent_lookup(true);
                        for page in pages {
                            let events: Vec<_> = page
                                .events
                                .iter()
                                .filter(|event| request.filter.matches(event, start))
                                .map(|event| request.filter.project(event))
                                .collect();
                            if !events.is_empty() {
                                let count = events.len();
                                if !send_out(
                                    state,
                                    out_tx,
                                    StreamMsg::Event {
                                        id: watch_id,
                                        revision: page.revision,
                                        events,
                                    },
                                )
                                .await
                                {
                                    return false;
                                }
                                record_watch_events_sent(count);
                            }
                        }
                        state.insert_synced(
                            watch_id,
                            Synced {
                                start,
                                replayed: state.local_head,
                                delivered: state.local_head,
                                filter: request.filter,
                                progress_notify: request.progress_notify,
                            },
                        );
                    }
                    None => {
                        record_watch_recent_lookup(false);
                        let prev_kv = request.filter.prev_kv;
                        let progress_notify = request.progress_notify;
                        let task = tokio::spawn(sync_task(
                            Arc::clone(&state.watcher),
                            state.session_id,
                            watch_id,
                            request.filter,
                            progress_notify,
                            start,
                            sync_tx.clone(),
                        ));
                        state.insert_syncing(
                            watch_id,
                            Syncing {
                                task: task.abort_handle(),
                                start,
                                delivered: start - 1,
                                prev_kv,
                                progress_notify,
                            },
                        );
                    }
                }
            }
            true
        }
        SessionCmd::Cancel { watch_id } => {
            state.remove_handle(watch_id);
            send_out(
                state,
                out_tx,
                StreamMsg::Canceled {
                    id: watch_id,
                    revision: state.local_head,
                    compact_revision: 0,
                },
            )
            .await
        }
        SessionCmd::Progress { target } => {
            state.pending_progress = Some(
                state
                    .pending_progress
                    .map_or(target, |prev| prev.max(target)),
            );
            true
        }
    }
}

async fn handle_sync(
    state: &mut SessionState,
    sync_msg: SyncMsg,
    out_tx: &mpsc::Sender<StreamMsg>,
) -> bool {
    match sync_msg {
        SyncMsg::Page {
            watch_id,
            revision,
            events,
        } => {
            if !matches!(state.handles.get(&watch_id), Some(Handle::Syncing(_))) {
                return true;
            }
            if !events.is_empty() {
                let event_count = events.len();
                if !send_out(
                    state,
                    out_tx,
                    StreamMsg::Event {
                        id: watch_id,
                        revision,
                        events,
                    },
                )
                .await
                {
                    return false;
                }
                record_watch_events_sent(event_count);
            }
            if let Some(Handle::Syncing(syncing)) = state.handles.get_mut(&watch_id) {
                syncing.delivered = revision;
            }
            true
        }
        SyncMsg::Compacted {
            watch_id,
            revision,
            compact_revision,
        } => {
            if !matches!(state.handles.get(&watch_id), Some(Handle::Syncing(_))) {
                return true;
            }
            state.remove_handle(watch_id);
            send_out(
                state,
                out_tx,
                StreamMsg::Canceled {
                    id: watch_id,
                    revision,
                    compact_revision,
                },
            )
            .await
        }
        SyncMsg::TryHandoff {
            watch_id,
            next,
            filter,
            progress_notify,
            reply,
        } => {
            let Some(Handle::Syncing(syncing)) = state.handles.get(&watch_id) else {
                let _ = reply.send(None);
                return true;
            };
            if next <= state.local_head {
                let _ = reply.send(Some(state.local_head));
                return true;
            }
            let start = syncing.start;
            state.promote_to_synced(
                watch_id,
                Synced {
                    start,
                    replayed: next - 1,
                    delivered: next - 1,
                    filter,
                    progress_notify,
                },
            );
            let _ = reply.send(None);
            true
        }
    }
}

async fn handle_page(
    state: &mut SessionState,
    page: &ChangePage,
    out_tx: &mpsc::Sender<StreamMsg>,
    sync_tx: &mpsc::Sender<SyncMsg>,
) -> bool {
    state.local_head = state.local_head.max(page.revision);
    let mut outbound = Vec::new();
    let mut compacted = Vec::new();
    let mut downgrades = Vec::new();
    let mut advanced = Vec::new();

    for (&watch_id, handle) in &state.handles {
        let Handle::Synced(synced) = handle else {
            continue;
        };
        let next = synced.delivered.saturating_add(1).max(synced.start);
        if next < page.compact_revision {
            compacted.push(watch_id);
            continue;
        }
        if synced.filter.prev_kv && !page.has_prev_kv {
            let has_match = page
                .events
                .iter()
                .any(|event| synced.filter.matches(event, synced.replayed + 1));
            if has_match {
                downgrades.push((watch_id, next));
                continue;
            }
            advanced.push(watch_id);
            continue;
        }
        let matched: Vec<_> = page
            .events
            .iter()
            .filter(|event| synced.filter.matches(event, synced.replayed + 1))
            .map(|event| synced.filter.project(event))
            .collect();
        if !matched.is_empty() {
            outbound.push((watch_id, matched));
        }
        advanced.push(watch_id);
    }

    for watch_id in compacted {
        state.remove_handle(watch_id);
        if !send_out(
            state,
            out_tx,
            StreamMsg::Canceled {
                id: watch_id,
                revision: page.revision,
                compact_revision: page.compact_revision,
            },
        )
        .await
        {
            return false;
        }
    }

    for (watch_id, next) in downgrades {
        state.downgrade_to_syncing(watch_id, next, sync_tx);
    }

    for (watch_id, events) in outbound {
        let count = events.len();
        if !send_out(
            state,
            out_tx,
            StreamMsg::Event {
                id: watch_id,
                revision: page.revision,
                events,
            },
        )
        .await
        {
            return false;
        }
        record_watch_events_sent(count);
    }

    for watch_id in advanced {
        if let Some(Handle::Synced(synced)) = state.handles.get_mut(&watch_id) {
            synced.delivered = synced.delivered.max(page.revision);
        }
    }
    true
}

fn handle_lagged(
    state: &mut SessionState,
    page_rx: &mut broadcast::Receiver<Arc<ChangePage>>,
    sync_tx: &mpsc::Sender<SyncMsg>,
) {
    let (new_rx, new_head) = state.watcher.subscribe();
    *page_rx = new_rx;
    state.local_head = state.local_head.max(new_head);

    let mut downgrades = Vec::new();
    for (&watch_id, handle) in &mut state.handles {
        let Handle::Synced(synced) = handle else {
            continue;
        };
        let next = synced.delivered.saturating_add(1).max(synced.start);
        if next <= state.local_head {
            downgrades.push((watch_id, next));
        } else {
            synced.delivered = synced.delivered.max(state.local_head);
        }
    }
    let mut count = 0;
    for (watch_id, next) in downgrades {
        if state.downgrade_to_syncing(watch_id, next, sync_tx) {
            count += 1;
        }
    }
    record_watch_lagged_resync(count);
}

#[cfg(test)]
#[path = "../../tests/unit/watch_progress.rs"]
mod tests;
