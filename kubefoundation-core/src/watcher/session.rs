use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use super::forward::forward;
use super::sync::sync_task;
use super::{Inner, StreamMsg, Watcher};
use crate::Error;
use crate::command::{WatchCreate, WatchFilter};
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

pub(super) struct SessionEntry {
    pub(super) tx: mpsc::Sender<StreamMsg>,
    /// watch_id -> watcher meta info
    pub(super) handles: HashMap<i64, Handle>,
    pub(super) pending_progress: Option<i64>,
    pub(super) next_watch_id: i64,
    pub(super) forwarder: Option<AbortHandle>,
    pub(super) killed: Arc<Mutex<Option<Error>>>,
}

impl Watcher {
    pub(crate) fn session(self: &Arc<Self>, capacity: usize) -> Session {
        let (tx, rx) = mpsc::channel(capacity);
        let killed = Arc::new(Mutex::new(None));
        let session_id = {
            let mut inner = self.inner.lock().expect("watcher lock poisoned");
            let session_id = inner.next_session;
            inner.next_session += 1;
            inner.sessions.insert(
                session_id,
                SessionEntry {
                    tx: tx.clone(),
                    handles: HashMap::new(),
                    pending_progress: None,
                    next_watch_id: 0,
                    forwarder: None,
                    killed: Arc::clone(&killed),
                },
            );
            session_id
        };
        let task = tokio::spawn(forward(Arc::clone(self), session_id, tx));
        let mut inner = self.inner.lock().expect("watcher lock poisoned");
        if let Some(entry) = inner.sessions.get_mut(&session_id) {
            entry.forwarder = Some(task.abort_handle());
        } else {
            task.abort();
        }
        drop(inner);

        Session {
            watcher: Arc::clone(self),
            session_id,
            rx,
            killed,
        }
    }
}

pub(super) fn remove_session(
    inner: &mut Inner,
    session_id: u64,
) -> Option<Arc<Mutex<Option<Error>>>> {
    let entry = inner.sessions.remove(&session_id)?;
    if let Some(forwarder) = entry.forwarder {
        forwarder.abort();
    }
    for (_, handle) in entry.handles {
        if let Handle::Syncing(syncing) = handle {
            syncing.task.abort();
        }
    }
    Some(entry.killed)
}

pub(super) fn kill_session(inner: &mut Inner, session_id: u64, error: Error, reason: &'static str) {
    if let Some(killed) = remove_session(inner, session_id) {
        *killed.lock().expect("watcher lock poisoned") = Some(error);
        record_watch_session_killed(reason);
    }
}

pub(super) fn maybe_progress(entry: &mut SessionEntry) -> Option<StreamMsg> {
    let target = entry.pending_progress?;
    if entry.handles.values().all(|h| h.delivered() >= target) {
        entry.pending_progress = None;
        Some(StreamMsg::Progress {
            id: -1,
            revision: target,
        })
    } else {
        None
    }
}

pub(crate) struct Session {
    watcher: Arc<Watcher>,
    session_id: u64,
    rx: mpsc::Receiver<StreamMsg>,
    killed: Arc<Mutex<Option<Error>>>,
}

impl Session {
    pub(crate) async fn create(&self, request: WatchCreate) -> Result<(), Error> {
        let (current, compact) = self.watcher.store.watch_head().await?;
        let start = if request.start_revision == 0 {
            current + 1
        } else {
            request.start_revision
        };
        let (watch_id, tx) = {
            let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
            let entry = inner
                .sessions
                .get_mut(&self.session_id)
                .ok_or_else(|| self.killed_reason())?;
            let watch_id = entry.next_watch_id;
            entry.next_watch_id += 1;
            (watch_id, entry.tx.clone())
        };
        tx.send(StreamMsg::Created {
            id: watch_id,
            revision: current,
        })
        .await
        .map_err(|_| self.killed_reason())?;

        if start < compact {
            tx.send(StreamMsg::Canceled {
                id: watch_id,
                revision: current,
                compact_revision: compact,
            })
            .await
            .map_err(|_| self.killed_reason())?;
            return Ok(());
        }
        let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
        let Inner {
            cache, sessions, ..
        } = &mut *inner;
        let Some(entry) = sessions.get_mut(&self.session_id) else {
            return Err(self.killed_reason());
        };
        if start > cache.head {
            entry.handles.insert(
                watch_id,
                Handle::Synced(Synced {
                    start,
                    replayed: start - 1,
                    delivered: cache.head,
                    cursor: cache.seq,
                    filter: request.filter,
                    progress_notify: request.progress_notify,
                }),
            );
        } else {
            let progress_notify = request.progress_notify;
            let task = tokio::spawn(sync_task(
                Arc::clone(&self.watcher),
                self.session_id,
                watch_id,
                request.filter,
                progress_notify,
                start,
                entry.tx.clone(),
            ));
            entry.handles.insert(
                watch_id,
                Handle::Syncing(Syncing {
                    task: task.abort_handle(),
                    start,
                    delivered: start - 1,
                    progress_notify,
                }),
            );
        }
        Ok(())
    }

    pub(crate) async fn cancel(&self, watch_id: i64) -> Result<(), Error> {
        let taken = {
            let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
            let Inner {
                cache, sessions, ..
            } = &mut *inner;

            sessions.get_mut(&self.session_id).map(|entry| {
                if let Some(handle) = entry.handles.remove(&watch_id)
                    && let Handle::Syncing(syncing) = handle
                {
                    syncing.task.abort();
                }
                (entry.tx.clone(), cache.head)
            })
        };

        let Some((tx, revision)) = taken else {
            return Ok(());
        };
        tx.send(StreamMsg::Canceled {
            id: watch_id,
            revision,
            compact_revision: 0,
        })
        .await
        .map_err(|_| self.killed_reason())
    }

    pub(crate) async fn progress(&self) -> Result<(), Error> {
        let (target, _) = self.watcher.store.watch_head().await?;
        self.watcher.store.notify_changes();
        let Some((tx, msg)) = ({
            let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
            inner.sessions.get_mut(&self.session_id).and_then(|entry| {
                entry.pending_progress = Some(target);
                maybe_progress(entry).map(|msg| (entry.tx.clone(), msg))
            })
        }) else {
            return Ok(());
        };
        tx.send(msg).await.map_err(|_| self.killed_reason())
    }

    pub(crate) async fn recv(&mut self) -> Result<StreamMsg, Error> {
        match self.rx.recv().await {
            Some(msg) => Ok(msg),
            None => Err(self.killed_reason()),
        }
    }

    pub(crate) fn try_recv(&mut self) -> Option<StreamMsg> {
        self.rx.try_recv().ok()
    }

    fn killed_reason(&self) -> Error {
        self.killed
            .lock()
            .expect("watcher lock poisoned")
            .take()
            .unwrap_or_else(|| Error::Internal("watch session closed".into()))
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let mut inner = self.watcher.inner.lock().expect("watcher lock poisoned");
        remove_session(&mut inner, self.session_id);
    }
}
