use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use super::forward::forward;
use super::{StreamMsg, Watcher};
use crate::Error;
use crate::command::{Event, WatchCreate, WatchFilter};

pub(super) enum WatcherMode {
    Synced,
    Syncing(AbortHandle),
}

pub(super) struct WatcherEntry {
    pub(super) min_rev: i64,
    pub(super) cur_rev: i64,
    pub(super) filter: WatchFilter,
    pub(super) progress_notify: bool,
    pub(super) mode: WatcherMode,
}

impl WatcherEntry {
    pub(super) fn next_rev(&self) -> i64 {
        self.cur_rev.saturating_add(1).max(self.min_rev)
    }

    pub(super) fn is_synced(&self) -> bool {
        matches!(self.mode, WatcherMode::Synced)
    }

    pub(super) fn is_syncing(&self) -> bool {
        matches!(self.mode, WatcherMode::Syncing(_))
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
        reply: oneshot::Sender<Option<i64>>,
    },
}

impl Watcher {
    pub(crate) fn stream(self: &Arc<Self>) -> WatchStream {
        self.open_stream(self.config.event_queue)
    }

    fn open_stream(self: &Arc<Self>, capacity: usize) -> WatchStream {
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

#[cfg(all(test, feature = "fdb-tests"))]
impl Watcher {
    pub(crate) fn stream_with_capacity(self: &Arc<Self>, capacity: usize) -> WatchStream {
        self.open_stream(capacity)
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
