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
