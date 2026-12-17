// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use tokio::sync::oneshot;

use super::super::output::{OutQueue, OutQueueSender, TryPush, WatchStreamReceiver};
use super::super::sync::SyncPool;
use super::*;
use crate::command::ChangePage;
use crate::mvcc::ChangeCursor;

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn test_watch_stream_receiver_cancel_and_drop() {
    let queue = OutQueue::new(1);
    let out_tx = OutQueueSender::new(Arc::clone(&queue));
    let (close_tx, close_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = close_rx.await;
        Err(SessionError::Core(Error::data_loss(
            "sync corrupted",
            b"/k",
        )))
    });
    let mut receiver: WatchStreamReceiver<std::convert::Infallible> =
        WatchStreamReceiver::new(queue, task);

    drop(out_tx);
    let mut recv_fut = Box::pin(receiver.recv());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(recv_fut.as_mut().poll(&mut cx).is_pending());
    drop(recv_fut);

    close_tx.send(()).unwrap();
    let err = receiver.recv().await.err().expect("terminal DataLoss");
    assert!(matches!(err, SessionError::Core(Error::DataLoss(_))));
    assert!(receiver.recv().await.unwrap().is_none());

    let dropped = Arc::new(AtomicBool::new(false));
    let guard = DropFlag(Arc::clone(&dropped));
    let queue2 = OutQueue::new(1);
    let abort_task = tokio::spawn(async move {
        let _guard = guard;
        std::future::pending::<Result<(), SessionError<std::convert::Infallible>>>().await
    });
    tokio::task::yield_now().await;
    let receiver2 = WatchStreamReceiver::new(queue2, abort_task);
    drop(receiver2);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let queue3 = OutQueue::new(2);
    let out_tx3 = OutQueueSender::new(Arc::clone(&queue3));
    assert!(matches!(
        out_tx3.try_push(StreamMsg::Progress {
            watch_id: 0,
            revision: 1,
        }),
        TryPush::Pushed
    ));
    let abort_err_task = tokio::spawn(async move {
        Err::<(), SessionError<std::convert::Infallible>>(SessionError::Core(Error::Timeout))
    });
    let mut receiver3 = WatchStreamReceiver::new(Arc::clone(&queue3), abort_err_task);
    out_tx3.close_and_clear();
    assert!(queue3.is_empty());
    assert!(matches!(
        out_tx3.try_push(StreamMsg::Progress {
            watch_id: 0,
            revision: 2,
        }),
        TryPush::Closed
    ));
    assert!(matches!(
        receiver3.recv().await,
        Err(SessionError::Core(Error::Timeout))
    ));

    let queue4 = OutQueue::new(2);
    let out_tx4 = OutQueueSender::new(Arc::clone(&queue4));
    assert!(matches!(
        out_tx4.try_push(StreamMsg::Progress {
            watch_id: 1,
            revision: 10,
        }),
        TryPush::Pushed
    ));
    assert!(matches!(
        out_tx4.try_push(StreamMsg::Progress {
            watch_id: 2,
            revision: 20,
        }),
        TryPush::Pushed
    ));
    let ok_task = tokio::spawn(async move { Ok::<(), SessionError<std::convert::Infallible>>(()) });
    let mut receiver4 = WatchStreamReceiver::new(Arc::clone(&queue4), ok_task);
    let mut closed_fut = Box::pin(out_tx4.closed());
    assert!(closed_fut.as_mut().poll(&mut cx).is_pending());
    assert!(matches!(
        receiver4.recv().await.unwrap(),
        Some(StreamMsg::Progress {
            watch_id: 1,
            revision: 10,
        })
    ));
    assert!(closed_fut.as_mut().poll(&mut cx).is_pending());
    drop(closed_fut);
    drop(out_tx4);
    assert!(matches!(
        receiver4.recv().await.unwrap(),
        Some(StreamMsg::Progress {
            watch_id: 2,
            revision: 20,
        })
    ));
    assert!(receiver4.recv().await.unwrap().is_none());

    let queue5 = OutQueue::new(2);
    let out_tx5 = OutQueueSender::new(Arc::clone(&queue5));
    let (err_tx5, err_rx5) = oneshot::channel();
    let blocked_err_task = tokio::spawn(async move {
        let _ = err_rx5.await;
        Err::<(), SessionError<std::convert::Infallible>>(SessionError::Core(Error::Timeout))
    });
    let mut receiver5 = WatchStreamReceiver::new(Arc::clone(&queue5), blocked_err_task);
    let recv_handle = tokio::spawn(async move { receiver5.recv().await });
    tokio::task::yield_now().await;
    assert!(!recv_handle.is_finished());
    out_tx5.close_and_clear();
    err_tx5.send(()).unwrap();
    let res5 = tokio::time::timeout(Duration::from_secs(1), recv_handle)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(res5, Err(SessionError::Core(Error::Timeout))));
}

struct FlagWaker(AtomicBool);

impl Wake for FlagWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn test_sync_pool_fair_poll_and_wakeup() {
    let ready_page = |rev: i64| ChangePage {
        events: Vec::new(),
        revision: rev,
        compact_revision: 0,
        compacted: false,
    };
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
    assert_eq!(pool.take_ready().unwrap().0, 10);

    let mut rr_pool = SyncPool::new();
    rr_pool.set_ready_slot(0, 100, 1, ready_page(1), ChangeCursor::default());
    rr_pool.set_ready_slot(3, 103, 4, ready_page(4), ChangeCursor::default());
    rr_pool.set_ready_slot(7, 107, 8, ready_page(8), ChangeCursor::default());
    assert_eq!(rr_pool.take_ready().unwrap().0, 100);
    rr_pool.set_ready_slot(0, 200, 2, ready_page(2), ChangeCursor::default());
    assert_eq!(rr_pool.take_ready().unwrap().0, 103);
    assert_eq!(rr_pool.take_ready().unwrap().0, 107);
    assert_eq!(rr_pool.take_ready().unwrap().0, 200);
    assert!(rr_pool.take_ready().is_none());
}
