use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::sync::{Mutex as AsyncMutex, oneshot};

use super::super::output::{OutQueue, OutQueueSender, TryPush, WatchStreamReceiver};
use super::super::sync::{ReadyCmd, SyncPool, poll_background_cx, step_background};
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

#[tokio::test]
async fn test_sync_pool_fair_poll_and_wakeup() {
    let mut pool = SyncPool::new();
    let polls_0 = Arc::new(AtomicUsize::new(0));
    let polls_1 = Arc::new(AtomicUsize::new(0));
    let ready_0 = Arc::new(AtomicBool::new(false));
    let saved_waker: Arc<AsyncMutex<Option<Waker>>> = Arc::new(AsyncMutex::new(None));

    let p0 = Arc::clone(&polls_0);
    let r0 = Arc::clone(&ready_0);
    let sw0 = Arc::clone(&saved_waker);
    pool.set_pending_slot(
        0,
        10,
        5,
        Box::pin(std::future::poll_fn(move |cx| {
            p0.fetch_add(1, Ordering::AcqRel);
            if r0.load(Ordering::Acquire) {
                Poll::Ready(Ok((
                    ChangePage {
                        events: Vec::new(),
                        revision: 12,
                        compact_revision: 0,
                        compacted: false,
                    },
                    ChangeCursor::default(),
                )))
            } else {
                if let Ok(mut slot) = sw0.try_lock() {
                    *slot = Some(cx.waker().clone());
                }
                Poll::Pending
            }
        })),
    );

    let p1 = Arc::clone(&polls_1);
    pool.set_pending_slot(
        1,
        11,
        8,
        Box::pin(std::future::poll_fn(move |_cx| {
            p1.fetch_add(1, Ordering::AcqRel);
            Poll::Pending
        })),
    );

    let flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    let mut pending_cmd: Option<
        BoxFuture<'static, Result<ReadyCmd, SessionError<std::convert::Infallible>>>,
    > = None;
    let mut ready_cmd = None;

    assert!(matches!(
        poll_background_cx(&mut cx, &mut pending_cmd, &mut ready_cmd, &mut pool),
        Poll::Pending
    ));
    assert_eq!(polls_0.load(Ordering::Acquire), 1);
    assert_eq!(polls_1.load(Ordering::Acquire), 1);
    assert!(pool.take_ready().is_none());

    let waiter = tokio::spawn(async move {
        step_background(&mut pending_cmd, &mut ready_cmd, &mut pool)
            .await
            .unwrap();
        pool
    });
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished());

    ready_0.store(true, Ordering::Release);
    let w = saved_waker.lock().await.take().expect("registered waker");
    w.wake();

    let mut pool = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    let (wid, srev, page, _) = pool.take_ready().expect("ready slot 0");
    assert_eq!((wid, srev, page.revision), (10, 5, 12));
    assert!(pool.take_ready().is_none());
    assert!(pool.has_pending());

    let ready_page = |rev: i64| ChangePage {
        events: Vec::new(),
        revision: rev,
        compact_revision: 0,
        compacted: false,
    };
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
