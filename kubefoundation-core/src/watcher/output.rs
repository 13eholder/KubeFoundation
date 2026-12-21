// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::task::JoinHandle;

use super::{SessionError, StreamMsg};
use crate::Error;

struct OutQueueInner {
    queue: VecDeque<StreamMsg>,
    closed: bool,
}

/// Bounded mutex-backed handoff queue between a `WatchSession` task and its tonic output stream.
pub(super) struct OutQueue {
    capacity: usize,
    inner: Mutex<OutQueueInner>,
    space: Notify,
    data: Notify,
}

pub(super) enum TryPush {
    Pushed,
    Full(StreamMsg),
    Closed,
}

impl OutQueue {
    pub(super) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            inner: Mutex::new(OutQueueInner {
                queue: VecDeque::with_capacity(capacity.min(64)),
                closed: false,
            }),
            space: Notify::new(),
            data: Notify::new(),
        })
    }

    fn try_push(&self, msg: StreamMsg) -> TryPush {
        let mut inner = self.inner.lock().expect("watch out queue poisoned");
        if inner.closed {
            return TryPush::Closed;
        }
        if inner.queue.len() >= self.capacity {
            return TryPush::Full(msg);
        }
        inner.queue.push_back(msg);
        drop(inner);
        self.data.notify_one();
        TryPush::Pushed
    }

    fn close(&self) {
        let mut inner = self.inner.lock().expect("watch out queue poisoned");
        inner.closed = true;
        drop(inner);
        self.data.notify_waiters();
        self.space.notify_waiters();
    }

    fn close_and_clear(&self) {
        let dropped = {
            let mut inner = self.inner.lock().expect("watch out queue poisoned");
            inner.closed = true;
            std::mem::take(&mut inner.queue)
        };
        self.data.notify_waiters();
        self.space.notify_waiters();
        drop(dropped);
    }

    fn space_notified(&self) -> Notified<'_> {
        self.space.notified()
    }

    async fn closed(&self) {
        loop {
            let notified = self.space.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.lock().expect("watch out queue poisoned").closed {
                return;
            }
            notified.await;
        }
    }

    async fn pop(&self) -> Option<StreamMsg> {
        loop {
            let notified = self.data.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut inner = self.inner.lock().expect("watch out queue poisoned");
                if let Some(msg) = inner.queue.pop_front() {
                    drop(inner);
                    self.space.notify_one();
                    return Some(msg);
                }
                if inner.closed {
                    return None;
                }
            }
            notified.await;
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.inner
            .lock()
            .expect("watch out queue poisoned")
            .queue
            .is_empty()
    }
}

pub(super) struct OutQueueSender(Arc<OutQueue>);

impl OutQueueSender {
    pub(super) fn new(queue: Arc<OutQueue>) -> Self {
        Self(queue)
    }

    pub(super) fn try_push(&self, msg: StreamMsg) -> TryPush {
        self.0.try_push(msg)
    }

    pub(super) fn space_notified(&self) -> Notified<'_> {
        self.0.space_notified()
    }

    pub(super) async fn closed(&self) {
        self.0.closed().await
    }

    pub(super) fn close_and_clear(&self) {
        self.0.close_and_clear();
    }
}

impl Drop for OutQueueSender {
    fn drop(&mut self) {
        self.0.close();
    }
}

pub(crate) struct WatchStreamReceiver<E> {
    queue: Arc<OutQueue>,
    task: Option<JoinHandle<Result<(), SessionError<E>>>>,
}

impl<E> WatchStreamReceiver<E> {
    pub(super) fn new(queue: Arc<OutQueue>, task: JoinHandle<Result<(), SessionError<E>>>) -> Self {
        Self {
            queue,
            task: Some(task),
        }
    }

    pub(crate) async fn recv(&mut self) -> Result<Option<StreamMsg>, SessionError<E>> {
        if let Some(msg) = self.queue.pop().await {
            return Ok(Some(msg));
        }
        let Some(task) = self.task.as_mut() else {
            return Ok(None);
        };
        let res = task.await;
        self.task = None;
        match res {
            Ok(Ok(())) => Ok(None),
            Ok(Err(err)) => Err(err),
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(err) => Err(SessionError::Core(Error::Internal(format!(
                "watch stream task failed: {err}"
            )))),
        }
    }
}

impl<E> Drop for WatchStreamReceiver<E> {
    fn drop(&mut self) {
        self.queue.close_and_clear();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
