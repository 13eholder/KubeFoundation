use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use super::forward::forward;
use super::{StreamMsg, Watcher};
use crate::Error;
use crate::command::{Event, WatchCreate, WatchFilter};

pub(super) struct SyncingWatcher {
    pub(super) task: AbortHandle,
    pub(super) min_rev: i64,
    pub(super) cur_rev: i64,
    pub(super) prev_kv: bool,
    pub(super) progress_notify: bool,
}

pub(super) struct SyncedWatcher {
    pub(super) min_rev: i64,
    pub(super) handoff_rev: i64,
    pub(super) cur_rev: i64,
    pub(super) filter: WatchFilter,
    pub(super) progress_notify: bool,
}

pub(super) enum WatcherState {
    Syncing(SyncingWatcher),
    Synced(SyncedWatcher),
}

impl WatcherState {
    pub(super) fn cur_rev(&self) -> i64 {
        match self {
            WatcherState::Syncing(syncing) => syncing.cur_rev,
            WatcherState::Synced(synced) => synced.cur_rev,
        }
    }

    pub(super) fn min_rev(&self) -> i64 {
        match self {
            WatcherState::Syncing(syncing) => syncing.min_rev,
            WatcherState::Synced(synced) => synced.min_rev,
        }
    }

    pub(super) fn progress_notify(&self) -> bool {
        match self {
            WatcherState::Syncing(syncing) => syncing.progress_notify,
            WatcherState::Synced(synced) => synced.progress_notify,
        }
    }
}

pub(super) enum StreamCmd {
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
        next_rev: i64,
        filter: WatchFilter,
        progress_notify: bool,
        reply: oneshot::Sender<Option<i64>>,
    },
}

impl Watcher {
    pub(crate) fn stream(self: &Arc<Self>, capacity: usize) -> WatchStream {
        let (out_tx, out_rx) = mpsc::channel(capacity);
        let (cmd_tx, cmd_rx) = mpsc::channel(capacity);
        let (close_tx, close_rx) = oneshot::channel();
        let task = tokio::spawn(forward(Arc::clone(self), cmd_rx, out_tx, close_tx));

        WatchStream {
            control: WatchStreamControl {
                watcher: Arc::clone(self),
                cmd_tx,
            },
            receiver: WatchStreamReceiver {
                rx: out_rx,
                close_rx: Some(close_rx),
                forwarder: task.abort_handle(),
            },
        }
    }
}

pub(crate) struct WatchStreamControl {
    watcher: Arc<Watcher>,
    cmd_tx: mpsc::Sender<StreamCmd>,
}

impl WatchStreamControl {
    pub(crate) async fn create(&self, request: WatchCreate) -> Result<bool, Error> {
        let (current, compact) = self.watcher.mvcc.watch_create_snapshot().await?;
        Ok(self
            .cmd_tx
            .send(StreamCmd::Create {
                request,
                current,
                compact,
            })
            .await
            .is_ok())
    }

    pub(crate) async fn cancel(&self, watch_id: i64) -> bool {
        self.cmd_tx
            .send(StreamCmd::Cancel { watch_id })
            .await
            .is_ok()
    }

    pub(crate) async fn progress(&self) -> Result<bool, Error> {
        let target = self.watcher.mvcc.current_revision().await?;
        self.watcher.request_progress(target);
        Ok(self
            .cmd_tx
            .send(StreamCmd::Progress { target })
            .await
            .is_ok())
    }
}

pub(crate) struct WatchStreamReceiver {
    rx: mpsc::Receiver<StreamMsg>,
    close_rx: Option<oneshot::Receiver<Result<(), Error>>>,
    forwarder: AbortHandle,
}

impl WatchStreamReceiver {
    pub(crate) async fn recv(&mut self) -> Result<Option<StreamMsg>, Error> {
        if let Some(msg) = self.rx.recv().await {
            return Ok(Some(msg));
        }
        let Some(close_rx) = self.close_rx.as_mut() else {
            return Ok(None);
        };
        let res = close_rx.await;
        self.close_rx = None;
        match res {
            Ok(Ok(())) => Ok(None),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(Error::Internal("watch stream closed".into())),
        }
    }
}

impl Drop for WatchStreamReceiver {
    fn drop(&mut self) {
        self.forwarder.abort();
    }
}

pub(crate) struct WatchStream {
    control: WatchStreamControl,
    receiver: WatchStreamReceiver,
}

impl WatchStream {
    pub(crate) fn split(self) -> (WatchStreamControl, WatchStreamReceiver) {
        (self.control, self.receiver)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/watch_stream.rs"]
mod tests;
