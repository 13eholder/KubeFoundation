use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use super::forward::forward;
use super::{StreamMsg, Watcher};
use crate::Error;
use crate::command::{Event, WatchCreate, WatchFilter};

pub(super) struct Syncing {
    pub(super) task: AbortHandle,
    pub(super) start: i64,
    pub(super) delivered: i64,
    pub(super) prev_kv: bool,
    pub(super) progress_notify: bool,
}

pub(super) struct Synced {
    pub(super) start: i64,
    pub(super) replayed: i64,
    pub(super) delivered: i64,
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

pub(super) struct SessionHandle {
    pub(super) forwarder: Option<AbortHandle>,
    pub(super) close_state: Arc<Mutex<CloseState>>,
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

pub(crate) enum SyncMsg {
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
        reply: oneshot::Sender<Option<i64>>,
    },
}

impl Watcher {
    pub(crate) fn session(self: &Arc<Self>, capacity: usize) -> Session {
        let (out_tx, out_rx) = mpsc::channel(capacity);
        let (cmd_tx, cmd_rx) = mpsc::channel(capacity);
        let close_state = Arc::new(Mutex::new(CloseState::Open));
        let session_id = self.register_session(Arc::clone(&close_state));
        let task = tokio::spawn(forward(Arc::clone(self), session_id, cmd_rx, out_tx));
        self.attach_forwarder(session_id, task.abort_handle());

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
        let (current, compact) = self.watcher.mvcc.watch_create_snapshot().await?;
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
        let target = self.watcher.mvcc.current_revision().await?;
        self.watcher.request_progress(target);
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
        self.watcher.remove_session(self.session_id);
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

    pub(crate) async fn progress(&self) -> Result<(), Error> {
        self.control.progress().await
    }

    pub(crate) async fn cancel(&self, watch_id: i64) -> Result<(), Error> {
        self.control.cancel(watch_id).await
    }

    pub(crate) async fn recv(&mut self) -> Result<StreamMsg, Error> {
        self.receiver
            .recv()
            .await?
            .ok_or_else(|| Error::Internal("watch session closed".into()))
    }
}
