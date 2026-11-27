use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Waker};
use std::time::Duration;

use tokio::sync::oneshot;

use super::*;

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn test_watch_stream_receiver_cancel_and_drop() {
    let (out_tx, out_rx) = mpsc::channel(1);
    let (close_tx, close_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = close_rx.await;
        Err(SessionError::Core(Error::data_loss(
            "sync corrupted",
            b"/k",
        )))
    });
    let mut receiver: WatchStreamReceiver<std::convert::Infallible> = WatchStreamReceiver {
        rx: out_rx,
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
    let (_out_tx2, out_rx2) = mpsc::channel(1);
    let abort_task = tokio::spawn(async move {
        let _guard = guard;
        std::future::pending::<Result<(), SessionError<std::convert::Infallible>>>().await
    });
    tokio::task::yield_now().await;
    let receiver2 = WatchStreamReceiver {
        rx: out_rx2,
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
}

#[test]
fn test_sync_pool_cancel_queued() {
    let mut pool = SyncPool::new();
    for idx in 0..SYNC_CONCURRENCY {
        pool.slots[idx] = Some(SyncSlot {
            watch_id: idx as i64 + 1,
            start_rev: 1,
            state: SyncSlotState::Pending(Box::pin(std::future::pending())),
        });
    }
    pool.enqueue(9);
    pool.enqueue(10);
    pool.enqueue(10);
    assert!(pool.has_pending());
    assert!(!pool.has_ready());
    assert_eq!(pool.wait_queue, VecDeque::from([9, 10]));

    pool.remove(9);
    assert!(!pool.wait_set.contains(&9));
    assert_eq!(pool.wait_queue, VecDeque::from([10]));
    assert!(pool.slots.iter().all(Option::is_some));

    pool.remove(3);
    assert!(pool.slots[2].is_none());
    assert_eq!(pool.slots.iter().filter(|s| s.is_some()).count(), 7);
    assert_eq!(pool.wait_queue, VecDeque::from([10]));

    pool.remove(10);
    assert!(pool.wait_queue.is_empty());
    assert!(pool.wait_set.is_empty());
}
