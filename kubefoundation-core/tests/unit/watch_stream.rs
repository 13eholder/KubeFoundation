use std::future::Future;
use std::task::{Context, Waker};

use super::*;

#[tokio::test]
async fn test_watch_stream_receiver_cancel_preserves_terminal_error() {
    let (out_tx, out_rx) = mpsc::channel(1);
    let (close_tx, close_rx) = oneshot::channel();
    let task = tokio::spawn(std::future::pending::<()>());
    let mut receiver = WatchStreamReceiver {
        rx: out_rx,
        close_rx: Some(close_rx),
        forwarder: task.abort_handle(),
    };

    drop(out_tx);
    let mut recv_fut = Box::pin(receiver.recv());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(recv_fut.as_mut().poll(&mut cx).is_pending());
    drop(recv_fut);

    close_tx
        .send(Err(Error::data_loss("sync corrupted", b"/k")))
        .unwrap();
    let err = receiver.recv().await.err().expect("terminal DataLoss");
    assert!(matches!(err, Error::DataLoss(_)));
    assert!(receiver.recv().await.unwrap().is_none());
}
