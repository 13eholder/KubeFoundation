use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use super::forward::forward;
use super::{Inner, StreamMsg, Watcher};
use crate::Error;
use crate::command::{Event, WatchCreate, WatchFilter};
use crate::metrics::record_watch_session_killed;

pub(super) struct Syncing {
    pub(super) task: AbortHandle,
    pub(super) start: i64,
    pub(super) delivered: i64,
    pub(super) progress_notify: bool,
}

pub(super) struct Synced {
    pub(super) start: i64,
    pub(super) replayed: i64,
    pub(super) delivered: i64,
    pub(super) cursor: u64,
    pub(super) filter: WatchFilter,
    pub(super) progress_notify: bool,
}

pub(super) enum Handle {
    Syncing(Syncing),
    Synced(Synced),
}

impl Handle {
    pub(super) fn delivered(&self) -> i64 {
        match self {
            Handle::Syncing(syncing) => syncing.delivered,
            Handle::Synced(synced) => synced.delivered,
        }
    }

    pub(super) fn start(&self) -> i64 {
        match self {
            Handle::Syncing(syncing) => syncing.start,
            Handle::Synced(synced) => synced.start,
        }
    }

    pub(super) fn progress_notify(&self) -> bool {
        match self {
            Handle::Syncing(syncing) => syncing.progress_notify,
            Handle::Synced(synced) => synced.progress_notify,
        }
    }
}

pub(super) enum CloseState {
    Open,
    Closed,
    Killed(Error),
}

pub(super) enum SessionCmd {
    Create {
        request: WatchCreate,
        current: i64,
        compact: i64,
    },
    Cancel {
        watch_id: i64,
    },
    Progress {
        target: i64,
    },
}

pub(super) enum SyncMsg {
    Page {
        watch_id: i64,
        revision: i64,
        events: Vec<Event>,
    },
    Compacted {
        watch_id: i64,
        revision: i64,
        compact_revision: i64,
    },
    TryHandoff {
        watch_id: i64,
        next: i64,
        filter: WatchFilter,
        progress_notify: bool,
        reply: oneshot::Sender<bool>,
    },
}

pub(super) struct SessionEntry {
    pub(super) handles: HashMap<i64, Handle>,
    pub(super) pending_progress: Option<i64>,
    pub(super) next_watch_id: i64,
    pub(super) forwarder: Option<AbortHandle>,
    pub(super) close_state: Arc<Mutex<CloseState>>,
}

impl Watcher {
    pub(crate) fn session(self: &Arc<Self>, capacity: usize) -> Session {
        let (out_tx, out_rx) = mpsc::channel(capacity);
        let (cmd_tx, cmd_rx) = mpsc::channel(capacity);
        let close_state = Arc::new(Mutex::new(CloseState::Open));
        let session_id = {
            let mut inner = self.inner.lock().expect("watcher lock poisoned");
            let session_id = inner.next_session;
            inner.next_session += 1;
            inner.sessions.insert(
                session_id,
                SessionEntry {
                    handles: HashMap::new(),
                    pending_progress: None,
                    next_watch_id: 0,
                    forwarder: None,
                    close_state: Arc::clone(&close_state),
                },
            );
            session_id
        };
        let task = tokio::spawn(forward(Arc::clone(self), session_id, cmd_rx, out_tx));
        let mut inner = self.inner.lock().expect("watcher lock poisoned");
        if let Some(entry) = inner.sessions.get_mut(&session_id) {
            entry.forwarder = Some(task.abort_handle());
        } else {
            task.abort();
        }
        drop(inner);

        Session {
            control: SessionControl {
                watcher: Arc::clone(self),
                cmd_tx,
                close_state: Arc::clone(&close_state),
            },
            receiver: SessionReceiver {
                watcher: Arc::clone(self),
                session_id,
                rx: out_rx,
                close_state,
            },
        }
    }
}

pub(super) fn remove_session(inner: &mut Inner, session_id: u64) -> Option<Arc<Mutex<CloseState>>> {
    let entry = inner.sessions.remove(&session_id)?;
    if let Some(forwarder) = entry.forwarder {
        forwarder.abort();
    }
    abort_syncing(entry.handles);
    Some(entry.close_state)
}

pub(super) fn close_session(inner: &mut Inner, session_id: u64) {
    let Some(entry) = inner.sessions.remove(&session_id) else {
        return;
    };
    abort_syncing(entry.handles);
    let mut state = entry.close_state.lock().expect("watcher lock poisoned");
    if matches!(*state, CloseState::Open) {
        *state = CloseState::Closed;
    }
}

pub(super) fn kill_session(inner: &mut Inner, session_id: u64, error: Error, reason: &'static str) {
    if let Some(close_state) = remove_session(inner, session_id) {
        *close_state.lock().expect("watcher lock poisoned") = CloseState::Killed(error);
        record_watch_session_killed(reason);
    }
}

fn abort_syncing(handles: HashMap<i64, Handle>) {
    for (_, handle) in handles {
        if let Handle::Syncing(syncing) = handle {
            syncing.task.abort();
        }
    }
}

pub(super) fn take_ready_progress(entry: &mut SessionEntry) -> Vec<StreamMsg> {
    let Some(target) = entry.pending_progress else {
        return Vec::new();
    };
    let all_ready = entry
        .handles
        .values()
        .all(|h| h.delivered() >= target || h.start() > target.saturating_add(1));
    if !all_ready {
        return Vec::new();
    }
    entry.pending_progress = None;
    let has_future = entry
        .handles
        .values()
        .any(|h| h.start() > target.saturating_add(1));
    if !has_future {
        return vec![StreamMsg::Progress {
            id: -1,
            revision: target,
        }];
    }
    let mut ids: Vec<i64> = entry
        .handles
        .iter()
        .filter_map(|(&id, h)| (h.start() <= target.saturating_add(1)).then_some(id))
        .collect();
    ids.sort_unstable();
    ids.into_iter()
        .map(|id| StreamMsg::Progress {
            id,
            revision: target,
        })
        .collect()
}

fn take_close_state(close_state: &Mutex<CloseState>) -> CloseState {
    let mut guard = close_state.lock().expect("watcher lock poisoned");
    match std::mem::replace(&mut *guard, CloseState::Open) {
        CloseState::Closed => {
            *guard = CloseState::Closed;
            CloseState::Closed
        }
        other => other,
    }
}

fn take_close_error(close_state: &Mutex<CloseState>) -> Error {
    match take_close_state(close_state) {
        CloseState::Killed(err) => err,
        CloseState::Closed | CloseState::Open => Error::Internal("watch session closed".into()),
    }
}

pub(crate) struct SessionControl {
    watcher: Arc<Watcher>,
    cmd_tx: mpsc::Sender<SessionCmd>,
    close_state: Arc<Mutex<CloseState>>,
}

impl SessionControl {
    pub(crate) async fn create(&self, request: WatchCreate) -> Result<(), Error> {
        let (current, compact) = self.watcher.store.watch_head().await?;
        self.cmd_tx
            .send(SessionCmd::Create {
                request,
                current,
                compact,
            })
            .await
            .map_err(|_| take_close_error(&self.close_state))
    }

    pub(crate) async fn cancel(&self, watch_id: i64) -> Result<(), Error> {
        self.cmd_tx
            .send(SessionCmd::Cancel { watch_id })
            .await
            .map_err(|_| take_close_error(&self.close_state))
    }

    pub(crate) async fn progress(&self) -> Result<(), Error> {
        let (target, _) = self.watcher.store.watch_head().await?;
        self.watcher.store.notify_changes();
        self.cmd_tx
            .send(SessionCmd::Progress { target })
            .await
            .map_err(|_| take_close_error(&self.close_state))
    }
}

pub(crate) struct SessionReceiver {
    watcher: Arc<Watcher>,
    session_id: u64,
    rx: mpsc::Receiver<StreamMsg>,
    close_state: Arc<Mutex<CloseState>>,
}

impl SessionReceiver {
    pub(crate) async fn recv(&mut self) -> Result<Option<StreamMsg>, Error> {
        match self.rx.recv().await {
            Some(msg) => Ok(Some(msg)),
            None => match take_close_state(&self.close_state) {
                CloseState::Closed => Ok(None),
                CloseState::Killed(err) => Err(err),
                CloseState::Open => Err(Error::Internal("watch session closed".into())),
            },
        }
    }
}

impl Drop for SessionReceiver {
    fn drop(&mut self) {
        let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
        remove_session(&mut inner, self.session_id);
    }
}

pub(crate) struct Session {
    control: SessionControl,
    receiver: SessionReceiver,
}

impl Session {
    pub(crate) fn split(self) -> (SessionControl, SessionReceiver) {
        (self.control, self.receiver)
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Session {
    pub(crate) async fn create(&self, request: WatchCreate) -> Result<(), Error> {
        self.control.create(request).await
    }

    pub(crate) async fn recv(&mut self) -> Result<StreamMsg, Error> {
        self.receiver
            .recv()
            .await?
            .ok_or_else(|| Error::Internal("watch session closed".into()))
    }
}
