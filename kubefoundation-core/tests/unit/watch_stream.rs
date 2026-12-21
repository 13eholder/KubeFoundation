// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::timeout;

use super::super::output::{OutQueue, OutQueueSender, TryPush, WatchStreamReceiver};
use super::super::sync::SyncPool;
use super::*;
use crate::command::ChangePage;
use crate::mvcc::ChangeCursor;

type Receiver = WatchStreamReceiver<Infallible>;
const WAIT: Duration = Duration::from_secs(1);

fn progress(watch_id: i64, revision: i64) -> StreamMsg {
    StreamMsg::Progress { watch_id, revision }
}

fn stream(
    fut: impl Future<Output = Result<(), SessionError<Infallible>>> + Send + 'static,
) -> (OutQueueSender, Receiver) {
    let queue = OutQueue::new(2);
    let sender = OutQueueSender::new(Arc::clone(&queue));
    (sender, Receiver::new(queue, tokio::spawn(fut)))
}

#[tokio::test(start_paused = true)]
async fn test_cancelled_recv_preserves_terminal_error() {
    let (close, closing) = oneshot::channel();
    let (sender, mut receiver) = stream(async move {
        closing.await.unwrap();
        Err(SessionError::Core(Error::data_loss(
            "sync corrupted",
            b"/k",
        )))
    });
    drop(sender);

    {
        let mut recv = std::pin::pin!(receiver.recv());
        assert!(futures::poll!(&mut recv).is_pending());
    }
    close.send(()).unwrap();
    let terminal = timeout(WAIT, receiver.recv()).await.unwrap();
    let next = timeout(WAIT, receiver.recv()).await.unwrap();

    assert!(matches!(
        terminal,
        Err(SessionError::Core(Error::DataLoss(_)))
    ));
    assert!(next.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn test_receiver_drop_aborts_session() {
    let (running, started) = oneshot::channel();
    let (lifetime, stopped) = oneshot::channel::<()>();
    let queue = OutQueue::new(1);
    let sender = OutQueueSender::new(Arc::clone(&queue));
    let task = tokio::spawn(async move {
        let _lifetime = lifetime;
        running.send(()).unwrap();
        std::future::pending().await
    });
    let receiver = Receiver::new(Arc::clone(&queue), task);
    timeout(WAIT, started).await.unwrap().unwrap();
    assert!(matches!(sender.try_push(progress(1, 10)), TryPush::Pushed));
    let mut closed = std::pin::pin!(sender.closed());
    assert!(futures::poll!(&mut closed).is_pending());

    drop(receiver);

    assert!(futures::poll!(&mut closed).is_ready());
    assert!(queue.is_empty());
    assert!(timeout(WAIT, stopped).await.unwrap().is_err());
}

#[tokio::test(start_paused = true)]
async fn test_session_error_discards_queued_messages() {
    let (sender, mut receiver) = stream(async { Err(SessionError::Core(Error::Timeout)) });
    assert!(matches!(sender.try_push(progress(0, 1)), TryPush::Pushed));

    sender.close_and_clear();
    let send = sender.try_push(progress(0, 2));
    let recv = timeout(WAIT, receiver.recv()).await.unwrap();

    assert!(matches!(send, TryPush::Closed));
    assert!(matches!(recv, Err(SessionError::Core(Error::Timeout))));
}

#[tokio::test(start_paused = true)]
async fn test_sender_drop_drains_in_order() {
    let (sender, mut receiver) = stream(async { Ok(()) });
    assert!(matches!(sender.try_push(progress(1, 10)), TryPush::Pushed));
    assert!(matches!(sender.try_push(progress(2, 20)), TryPush::Pushed));

    drop(sender);
    let first = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
    let second = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
    let end = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();

    assert!(matches!(
        first,
        Some(StreamMsg::Progress {
            watch_id: 1,
            revision: 10
        })
    ));
    assert!(matches!(
        second,
        Some(StreamMsg::Progress {
            watch_id: 2,
            revision: 20
        })
    ));
    assert!(end.is_none());
}

#[tokio::test(start_paused = true)]
async fn test_full_queue_resumes_after_receive() {
    let (sender, mut receiver) = stream(async { Ok(()) });
    assert!(matches!(sender.try_push(progress(1, 10)), TryPush::Pushed));
    assert!(matches!(sender.try_push(progress(2, 20)), TryPush::Pushed));
    let TryPush::Full(unsent) = sender.try_push(progress(3, 30)) else {
        panic!("expected backpressure")
    };
    let mut space = std::pin::pin!(sender.space_notified());
    let mut closed = std::pin::pin!(sender.closed());
    assert!(futures::poll!(&mut space).is_pending());
    assert!(futures::poll!(&mut closed).is_pending());

    let first = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
    let retry = sender.try_push(unsent);

    assert!(matches!(
        first,
        Some(StreamMsg::Progress {
            watch_id: 1,
            revision: 10
        })
    ));
    assert!(futures::poll!(&mut space).is_ready());
    assert!(futures::poll!(&mut closed).is_pending());
    assert!(matches!(retry, TryPush::Pushed));
}

struct FlagWaker(AtomicBool);

impl Wake for FlagWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test(start_paused = true)]
async fn test_blocked_recv_wakes_on_session_error() {
    let (fail, failed) = oneshot::channel();
    let (sender, mut receiver) = stream(async move {
        failed.await.unwrap();
        Err(SessionError::Core(Error::Timeout))
    });
    let flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut recv = std::pin::pin!(receiver.recv());
    assert!(
        recv.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    sender.close_and_clear();

    assert!(flag.0.load(Ordering::Acquire));
    fail.send(()).unwrap();
    let result = timeout(WAIT, recv).await.unwrap();
    assert!(matches!(result, Err(SessionError::Core(Error::Timeout))));
}

fn ready_page(revision: i64) -> ChangePage {
    ChangePage {
        events: Vec::new(),
        revision,
        compact_revision: 0,
        compacted: false,
    }
}

#[test]
fn test_sync_pool_wakeup() {
    let mut pool = SyncPool::new();
    let (tx0, rx0) = oneshot::channel();
    let (tx1, rx1) = oneshot::channel();
    for (idx, rx) in [rx0, rx1].into_iter().enumerate() {
        pool.set_pending_slot(
            idx,
            10 + idx as i64,
            5,
            Box::pin(async move { Ok((rx.await.unwrap(), ChangeCursor::default())) }),
        );
    }
    let flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    assert!(!pool.poll_slots_cx(&mut cx).unwrap());

    tx1.send(ready_page(12)).unwrap();
    assert!(flag.0.swap(false, Ordering::AcqRel));
    assert!(pool.poll_slots_cx(&mut cx).unwrap());
    let (id, start, page, _) = pool.take_ready().unwrap();
    assert_eq!((id, start, page.revision), (11, 5, 12));
    assert!(pool.take_ready().is_none());

    tx0.send(ready_page(13)).unwrap();
    assert!(flag.0.load(Ordering::Acquire));
    assert!(pool.poll_slots_cx(&mut cx).unwrap());
    let (id, start, page, _) = pool.take_ready().unwrap();
    assert_eq!((id, start, page.revision), (10, 5, 13));
    assert!(pool.take_ready().is_none());
}

#[test]
fn test_sync_pool_fairness_under_refill() {
    let mut pool = SyncPool::new();
    let initial_slots = [(0, 100), (3, 103), (7, 107)];
    for (index, id) in initial_slots {
        pool.set_ready_slot(index, id, 1, ready_page(1), ChangeCursor::default());
    }
    let first = pool.take_ready().unwrap().0;
    let (freed, _) = initial_slots
        .into_iter()
        .find(|&(_, id)| id == first)
        .unwrap();

    pool.set_ready_slot(freed, 200, 2, ready_page(2), ChangeCursor::default());
    let mut initial = [
        first,
        pool.take_ready().unwrap().0,
        pool.take_ready().unwrap().0,
    ];
    let last = pool.take_ready().unwrap().0;

    initial.sort_unstable();
    assert_eq!(initial, [100, 103, 107]);
    assert_eq!(last, 200);
    assert!(pool.take_ready().is_none());
}
