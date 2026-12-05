use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::sync::{Mutex as AsyncMutex, oneshot};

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
    let out_tx = OutQueueSender(Arc::clone(&queue));
    let (close_tx, close_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = close_rx.await;
        Err(SessionError::Core(Error::data_loss(
            "sync corrupted",
            b"/k",
        )))
    });
    let mut receiver: WatchStreamReceiver<std::convert::Infallible> = WatchStreamReceiver {
        queue,
        task: Some(task),
    };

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
    let receiver2 = WatchStreamReceiver {
        queue: queue2,
        task: Some(abort_task),
    };
    drop(receiver2);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let queue3 = OutQueue::new(2);
    assert!(matches!(
        queue3.try_push(StreamMsg::Progress {
            watch_id: 0,
            revision: 1,
        }),
        TryPush::Pushed
    ));
    let abort_err_task = tokio::spawn(async move {
        Err::<(), SessionError<std::convert::Infallible>>(SessionError::Core(Error::Timeout))
    });
    let mut receiver3 = WatchStreamReceiver {
        queue: Arc::clone(&queue3),
        task: Some(abort_err_task),
    };
    queue3.abort();
    assert!(queue3.inner.lock().unwrap().queue.is_empty());
    assert!(matches!(
        receiver3.recv().await,
        Err(SessionError::Core(Error::Timeout))
    ));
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
    pool.slots[0] = Some(SyncSlot {
        watch_id: 10,
        start_rev: 5,
        state: SyncSlotState::Pending(Box::pin(std::future::poll_fn(move |cx| {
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
        }))),
    });

    let p1 = Arc::clone(&polls_1);
    pool.slots[1] = Some(SyncSlot {
        watch_id: 11,
        start_rev: 8,
        state: SyncSlotState::Pending(Box::pin(std::future::poll_fn(move |_cx| {
            p1.fetch_add(1, Ordering::AcqRel);
            Poll::Pending
        }))),
    });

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
}
