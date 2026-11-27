use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{WatchCancelRequest, WatchCreateRequest, WatchRequest};

use super::super::put_txn;
use super::*;
use crate::command::{KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::watcher::StreamMsg;

#[tokio::test]
async fn test_watch_periodic_progress() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(b"idle"),
                progress_notify: true,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let created = receive(&mut output).await;
    let heartbeat = receive(&mut output).await;
    assert_eq!(heartbeat.watch_id, created.watch_id);
    assert!(heartbeat.events.is_empty());
    assert!(!heartbeat.created && !heartbeat.canceled);
    assert!(heartbeat.header.unwrap().revision >= created.header.unwrap().revision);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_progress_order() {
    let server = Server::start_with_watch(WatchConfig {
        event_queue: 2,
        metrics_interval_ms: 10,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/progress-order";
    let mut latest = server
        .store
        .cas_txn(put_txn(key, b"init", 0))
        .await
        .unwrap()
        .revision;
    let start_rev = latest + 1;
    for i in 0..8u8 {
        latest = server
            .store
            .cas_txn(put_txn(key, &[i], latest))
            .await
            .unwrap()
            .revision;
    }
    let mut expected = Vec::new();
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let live = receive(&mut output).await;
    assert!(live.created);
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", start_rev))
        .await
        .unwrap();
    let historical = receive(&mut output).await;
    assert!(historical.created);

    let store = Arc::clone(&server.store);
    let writer = tokio::spawn(async move {
        let mut revs = Vec::new();
        for i in 8..40u8 {
            latest = store
                .cas_txn(put_txn(key, &[i], latest))
                .await
                .unwrap()
                .revision;
            revs.push(latest);
        }
        revs
    });
    let progress_sender = sender.clone();
    let requester = tokio::spawn(async move {
        for _ in 0..10 {
            progress(&progress_sender).await;
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    let mut live_revs = Vec::new();
    let mut hist_revs = Vec::new();
    let mut live_progress = 0i64;
    let mut hist_progress = 0i64;
    while live_revs.len() < 32 || hist_revs.len() < 40 {
        let msg = receive(&mut output).await;
        assert!(!msg.canceled);
        let is_progress = msg.events.is_empty() && !msg.created && !msg.canceled;
        if is_progress {
            let rev = msg.header.unwrap().revision;
            if msg.watch_id == -1 || msg.watch_id == live.watch_id {
                live_progress = live_progress.max(rev);
            }
            if msg.watch_id == -1 || msg.watch_id == historical.watch_id {
                hist_progress = hist_progress.max(rev);
            }
            continue;
        }
        for event in msg.events {
            let rev = event.kv.unwrap().mod_revision;
            if msg.watch_id == live.watch_id {
                assert!(rev > live_progress, "{rev} <= {live_progress}");
                live_revs.push(rev);
            } else if msg.watch_id == historical.watch_id {
                assert!(rev > hist_progress, "{rev} <= {hist_progress}");
                hist_revs.push(rev);
            }
        }
    }
    requester.await.unwrap();
    expected.extend(writer.await.unwrap());
    assert_eq!(live_revs, expected);
    assert_eq!(&hist_revs[8..], expected.as_slice());
    server.finish().await;
}

#[tokio::test]
async fn test_watch_future_progress() {
    let server = Server::start().await;
    let future_start = i64::MAX;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/live", b"", 0))
        .await
        .unwrap();
    let live = receive(&mut output).await;
    assert!(live.created);
    sender
        .send(create(b"/registry/pods/future", b"", future_start))
        .await
        .unwrap();
    let future = receive(&mut output).await;
    assert!(future.created);

    progress(&sender).await;
    let reply = receive(&mut output).await;
    assert!(reply.events.is_empty() && !reply.created && !reply.canceled);
    assert_eq!(reply.watch_id, live.watch_id);
    assert!(reply.header.unwrap().revision < future_start - 1);

    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: live.watch_id,
            })),
        })
        .await
        .unwrap();
    let canceled_live = receive(&mut output).await;
    assert!(canceled_live.canceled && canceled_live.watch_id == live.watch_id);

    progress(&sender).await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: future.watch_id,
            })),
        })
        .await
        .unwrap();
    let canceled_future = receive(&mut output).await;
    assert!(canceled_future.canceled && canceled_future.watch_id == future.watch_id);

    progress(&sender).await;
    let broadcast = receive(&mut output).await;
    assert!(broadcast.events.is_empty() && !broadcast.created && !broadcast.canceled);
    assert_eq!(broadcast.watch_id, -1);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_idle_progress() {
    let watch = WatchConfig {
        metrics_interval_ms: 10_000,
        ..WatchConfig::default()
    };
    let server = Server::start_with_watch(watch).await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);
    let start_rev = created.header.unwrap().revision;

    tokio::time::sleep(Duration::from_millis(50)).await;
    let reply = tokio::time::timeout(Duration::from_secs(1), async {
        progress(&sender).await;
        receive(&mut output).await
    })
    .await
    .unwrap();
    assert!(reply.events.is_empty() && !reply.created && !reply.canceled);
    assert_eq!(reply.watch_id, -1);
    assert!(reply.header.unwrap().revision > start_rev);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_lag_progress() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig::default()).await;
    let r1 = store
        .cas_txn(put_txn(b"/registry/pods/future-lag/k1", b"v1", 0))
        .await
        .unwrap()
        .revision;
    assert!(watcher.head() < r1);

    let future_start = i64::MAX;
    let (session, mut receiver) = watcher.stream_with_capacity(8).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/future-lag/live")),
                prev_kv: false,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: live_id, ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected Created for live");
    };

    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/future-lag/fut")),
                prev_kv: false,
            },
            start_revision: future_start,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: future_id,
        ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected Created for future");
    };

    session.progress().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(40), receiver.recv())
            .await
            .is_err()
    );

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let (pid, prev) = loop {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Progress {
                watch_id: id,
                revision,
            } => break (id, revision),
            StreamMsg::Event { .. } => {}
            StreamMsg::Created { .. } | StreamMsg::Canceled { .. } => {
                panic!("unexpected stream msg")
            }
        }
    };
    assert_eq!(pid, live_id);
    assert!(prev >= r1 && prev < future_start - 1);

    assert!(session.cancel(live_id).await);
    let StreamMsg::Canceled { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected cancel live");
    };
    assert_eq!(id, live_id);

    session.progress().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(60), receiver.recv())
            .await
            .is_err()
    );

    assert!(session.cancel(future_id).await);
    let StreamMsg::Canceled { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected cancel future");
    };
    assert_eq!(id, future_id);
    publisher.abort();
}

#[tokio::test]
async fn test_watch_periodic_progress_mixed() {
    let server = Server::start_with_watch(WatchConfig {
        progress_interval_ms: 100,
        ..WatchConfig::default()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    let (sender, mut output) = server.stream().await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(b"/registry/pods/ready"),
                start_revision: 1,
                progress_notify: true,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let created_a = receive(&mut output).await;
    assert!(created_a.created);
    let rev_a = created_a.header.unwrap().revision;
    let future_start = rev_a + (200_000i64 << 16);

    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(b"/registry/pods/future"),
                start_revision: future_start,
                progress_notify: true,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let mut saw_a = false;
    let mut saw_b = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let created_b = loop {
        let msg = tokio::time::timeout_at(deadline, output.message())
            .await
            .expect("waiting for future watch creation timed out")
            .unwrap()
            .unwrap();
        if msg.created {
            break msg;
        }
        assert!(msg.events.is_empty() && !msg.canceled);
        assert_eq!(msg.watch_id, created_a.watch_id);
        saw_a = true;
    };

    while !(saw_a && saw_b) {
        let msg = tokio::time::timeout_at(deadline, output.message())
            .await
            .expect("mixed ready and future periodic progress timed out")
            .unwrap()
            .unwrap();
        if msg.events.is_empty() && !msg.created && !msg.canceled {
            let rev = msg.header.unwrap().revision;
            if msg.watch_id == created_a.watch_id {
                saw_a = true;
            } else if msg.watch_id == created_b.watch_id {
                assert!(rev.saturating_add(1) >= future_start);
                saw_b = true;
            }
        }
    }

    progress(&sender).await;
    let explicit = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let msg = output.message().await.unwrap().unwrap();
            if msg.events.is_empty() && !msg.created && !msg.canceled && msg.watch_id == -1 {
                return msg;
            }
        }
    })
    .await
    .unwrap();
    assert!(explicit.header.unwrap().revision >= future_start - 1);

    drop(sender);
    server.finish().await;
}
