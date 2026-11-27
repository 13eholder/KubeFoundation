use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::maintenance_client::MaintenanceClient;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{
    StatusRequest, WatchCancelRequest, WatchCreateRequest, WatchRequest,
};
use tonic::Code;

use super::super::{leased_put, new_store, put_txn, write_multi_put};
use super::*;
use crate::command::{EventType, KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::util::now_ms;
use crate::watcher::StreamMsg;

#[tokio::test]
async fn test_watch_log_order() {
    let store = new_store().await;
    let initial = store.current_revision().await.unwrap();
    let mut expected = Vec::new();
    let mut revision = 0;
    for i in 0..40 {
        revision = store
            .cas_txn(put_txn(b"/registry/pods/hot", &[i], revision))
            .await
            .unwrap()
            .revision;
        expected.push(revision);
        if i % 3 == 0 {
            let key = format!("/registry/pods/other-{i}");
            expected.push(
                store
                    .cas_txn(put_txn(key.as_bytes(), b"other", 0))
                    .await
                    .unwrap()
                    .revision,
            );
        }
    }
    let target = store.current_revision().await.unwrap();
    let mut next = initial + 1;
    let mut revisions = Vec::new();
    while next <= target {
        let page = store
            .change_page(next, target, None, true, page_limit())
            .await
            .unwrap();
        assert!(page.revision >= next);
        for event in page.events {
            assert!(event.kv.mod_revision <= page.revision);
            revisions.push(event.kv.mod_revision);
        }
        next = page.revision + 1;
    }
    assert_eq!(revisions, expected);
    let hot = KeySpan::Point(Bytes::from_static(b"/registry/pods/hot"));
    let page = store
        .change_page(initial + 1, target, Some(&hot), true, page_limit())
        .await
        .unwrap();
    assert_eq!(page.events.len(), 15);
    assert!(
        page.events
            .iter()
            .all(|e| e.kv.key == b"/registry/pods/hot"[..])
    );
}

#[tokio::test]
async fn test_watch_event_versions() {
    use super::delete_txn;

    let store = new_store().await;
    let key = b"/registry/pods/events";
    let lease = store.put_lease(60, now_ms() + 60_000).await.unwrap();
    let first = store
        .cas_txn(leased_put(key, b"", 0, lease))
        .await
        .unwrap()
        .revision;
    let value: Vec<u8> = (0..(256 * 1024 + 13)).map(|i| (i % 251) as u8).collect();
    let second = store
        .cas_txn(put_txn(key, &value, first))
        .await
        .unwrap()
        .revision;
    assert!(
        !store
            .cas_txn(put_txn(key, b"wrong", first))
            .await
            .unwrap()
            .succeeded
    );
    let deleted = store
        .cas_txn(delete_txn(key, second))
        .await
        .unwrap()
        .revision;
    store.cas_txn(delete_txn(key, 0)).await.unwrap();
    let recreated = store
        .cas_txn(put_txn(key, b"new", 0))
        .await
        .unwrap()
        .revision;
    let page = store
        .change_page(
            first,
            store.current_revision().await.unwrap(),
            None,
            true,
            page_limit(),
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 4);
    let initial = &page.events[0].kv;
    assert_eq!(
        (
            initial.create_revision,
            initial.mod_revision,
            initial.version,
            initial.lease
        ),
        (first, first, 1, lease)
    );
    assert!(initial.value.is_empty());
    assert!(page.events[0].prev_kv.is_none());
    assert_eq!(page.events[1].prev_kv.as_ref(), Some(initial));
    assert_eq!(page.events[1].kv.value.as_ref(), value);
    let deletion = &page.events[2];
    assert_eq!(deletion.kind, EventType::Delete);
    let kv = &deletion.kv;
    assert_eq!(
        (kv.mod_revision, kv.version, kv.lease, kv.create_revision),
        (deleted, 0, 0, 0)
    );
    assert!(kv.value.is_empty());
    assert_eq!(deletion.prev_kv.as_ref().unwrap().mod_revision, second);
    assert_eq!(deletion.prev_kv.as_ref().unwrap().value.as_ref(), value);
    let new = &page.events[3];
    assert!(new.prev_kv.is_none());
    assert_eq!((new.kv.create_revision, new.kv.version), (recreated, 1));
}

#[tokio::test]
async fn test_watch_multi_cancel_future() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: 999,
            })),
        })
        .await
        .unwrap();
    sender.send(create(b"a", b"", 0)).await.unwrap();
    let first = receive(&mut output).await;
    assert!(first.created && !first.canceled);
    let a = first.watch_id;
    sender.send(create(b"b", b"\0", 0)).await.unwrap();
    let b = receive(&mut output).await.watch_id;
    assert_ne!(a, b);
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: a,
            })),
        })
        .await
        .unwrap();
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: a,
            })),
        })
        .await
        .unwrap();
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, a);
    server
        .store
        .cas_txn(put_txn(b"a", b"ignored", 0))
        .await
        .unwrap();
    let written = server
        .store
        .cas_txn(put_txn(b"c", b"kept", 0))
        .await
        .unwrap()
        .revision;
    let event = receive(&mut output).await;
    assert_eq!(event.watch_id, b);
    assert_eq!(event.events[0].kv.as_ref().unwrap().mod_revision, written);
    progress(&sender).await;
    assert_eq!(receive(&mut output).await.watch_id, -1);
    sender.send(create(b"future", b"", i64::MAX)).await.unwrap();
    let future = receive(&mut output).await;
    assert!(future.created && !future.canceled);
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: future.watch_id,
            })),
        })
        .await
        .unwrap();
    assert!(receive(&mut output).await.canceled);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_invalid_create() {
    let server = Server::start().await;
    let base = WatchCreateRequest {
        key: Bytes::from_static(b"key"),
        ..Default::default()
    };
    for (request, code) in [
        (WatchCreateRequest::default(), Code::InvalidArgument),
        (
            WatchCreateRequest {
                start_revision: -1,
                ..base.clone()
            },
            Code::InvalidArgument,
        ),
        (
            WatchCreateRequest {
                watch_id: -1,
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                watch_id: 5,
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                fragment: true,
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                filters: vec![0],
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                filters: vec![99],
                ..base
            },
            Code::Unimplemented,
        ),
    ] {
        let (sender, mut output) = server.stream().await;
        sender.send(create(b"key", b"", 0)).await.unwrap();
        assert!(receive(&mut output).await.created);
        sender
            .send(WatchRequest {
                request_union: Some(RequestUnion::CreateRequest(request)),
            })
            .await
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), output.message())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert!(output.message().await.unwrap().is_none());
    }
    let (sender, mut output) = server.stream().await;
    sender.send(create(b"key", b"", 0)).await.unwrap();
    assert!(receive(&mut output).await.created);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_input_closed() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender.send(create(b"key", b"", 0)).await.unwrap();
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: 0,
            })),
        })
        .await
        .unwrap();
    drop(sender);
    let created = receive(&mut output).await;
    assert!(created.created && !created.canceled);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, created.watch_id);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), output.message())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    server.finish().await;
}

#[tokio::test]
async fn test_watch_ttl_status() {
    let server = Server::start().await;
    let mut status = MaintenanceClient::connect(server.endpoint.clone())
        .await
        .unwrap();
    let response = status.status(StatusRequest {}).await.unwrap().into_inner();
    assert_eq!(response.version, "3.6.5");
    let header = response.header.unwrap();
    assert!(header.revision > 0);
    assert_eq!(header.raft_term, 1);
    assert_eq!(
        (response.leader, response.raft_term, response.raft_index),
        (header.member_id, 1, 0)
    );
    assert_eq!(response.leader, 1);
    let key = b"/registry/pods/ttl-watch";
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", 0)).await.unwrap();
    assert!(receive(&mut output).await.created);
    let lease = server.lessor.grant(5).await.unwrap().0;
    let written = server
        .store
        .cas_txn(leased_put(key, b"expires", 0, lease))
        .await
        .unwrap()
        .revision;
    let put = receive(&mut output).await.events.remove(0);
    assert_eq!(put.kv.as_ref().unwrap().lease, lease);
    let delete = receive(&mut output).await.events.remove(0);
    assert_eq!(
        delete.r#type,
        kubefoundation_proto::mvccpb::event::EventType::Delete as i32
    );
    assert_eq!(delete.prev_kv, put.kv);
    assert!(delete.kv.unwrap().mod_revision > written);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_need_prev_kv() {
    let server = Server::start().await;
    let key = b"/registry/pods/prev-kv-opt";
    let r1 = server
        .store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = server
        .store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let head = server.store.current_revision().await.unwrap();
    let no_prev = server
        .store
        .change_page(r2, head, None, false, page_limit())
        .await
        .unwrap();
    assert_eq!(no_prev.events.len(), 1);
    assert!(no_prev.events[0].prev_kv.is_none());

    let with_prev = server
        .store
        .change_page(r2, head, None, true, page_limit())
        .await
        .unwrap();
    assert_eq!(
        with_prev.events[0].prev_kv.as_ref().unwrap().value.as_ref(),
        b"v1"
    );

    let (sender_no_prev, mut out_no_prev) = server.stream().await;
    sender_no_prev
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(key),
                prev_kv: false,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    assert!(receive(&mut out_no_prev).await.created);

    let r3 = server
        .store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;
    let e3 = receive(&mut out_no_prev).await.events.remove(0);
    assert_eq!(e3.kv.as_ref().unwrap().mod_revision, r3);
    assert!(e3.prev_kv.is_none());

    let (sender_prev, mut out_prev) = server.stream().await;
    sender_prev.send(create(key, b"", 0)).await.unwrap();
    assert!(receive(&mut out_prev).await.created);

    let r4 = server
        .store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    let e4_no_prev = receive(&mut out_no_prev).await.events.remove(0);
    assert_eq!(e4_no_prev.kv.as_ref().unwrap().mod_revision, r4);
    assert!(e4_no_prev.prev_kv.is_none());

    let e4_prev = receive(&mut out_prev).await.events.remove(0);
    assert_eq!(e4_prev.kv.as_ref().unwrap().mod_revision, r4);
    assert_eq!(e4_prev.prev_kv.as_ref().unwrap().value.as_ref(), b"v3");
    server.finish().await;
}

#[tokio::test]
async fn test_watch_same_revision_order() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);

    let ordered: Vec<(&[u8], &[u8])> = vec![
        (b"/registry/pods/ord-z", b"v0"),
        (b"/registry/pods/ord-a", b"v1"),
        (b"/registry/pods/ord-m", b"v2"),
        (b"/registry/pods/ord-b", b"v3"),
    ];
    let rev = write_multi_put(&server.store, &ordered).await;

    let mut received = Vec::new();
    while received.len() < ordered.len() {
        let msg = receive(&mut output).await;
        for event in msg.events {
            let kv = event.kv.unwrap();
            assert_eq!(kv.mod_revision, rev);
            received.push((kv.key.to_vec(), kv.value.to_vec()));
        }
    }
    let expected: Vec<(Vec<u8>, Vec<u8>)> = ordered
        .into_iter()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect();
    assert_eq!(received, expected);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_start_visibility() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig::default()).await;
    let prefix = KeySpan::From(Bytes::from_static(b"/registry/pods/causal/"));

    let r1 = store
        .cas_txn(put_txn(b"/registry/pods/causal/k1", b"v1", 0))
        .await
        .unwrap()
        .revision;
    assert!(watcher.head() < r1);

    let (s_from_r1, mut s_from_r1_rx) = watcher.stream_with_capacity(8).split();
    s_from_r1
        .create(WatchCreate {
            filter: WatchFilter {
                keys: prefix.clone(),
                prev_kv: true,
            },
            start_revision: r1,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { .. } = s_from_r1_rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created for s_from_r1");
    };

    let r2 = store
        .cas_txn(put_txn(b"/registry/pods/causal/k2", b"v2", 0))
        .await
        .unwrap()
        .revision;

    let (s_zero, mut s_zero_rx) = watcher.stream_with_capacity(8).split();
    s_zero
        .create(WatchCreate {
            filter: WatchFilter {
                keys: prefix,
                prev_kv: false,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        revision: created_rev,
        ..
    } = s_zero_rx.recv().await.unwrap().unwrap()
    else {
        panic!("expected Created for s_zero");
    };
    assert!(created_rev >= r2);

    let r3 = store
        .cas_txn(put_txn(b"/registry/pods/causal/k3", b"v3", 0))
        .await
        .unwrap()
        .revision;

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let r1_events = drain_events_until_progress(&s_from_r1, &mut s_from_r1_rx, r3, false).await;
    let zero_events = drain_events_until_progress(&s_zero, &mut s_zero_rx, r3, false).await;

    assert_eq!(
        r1_events
            .into_iter()
            .map(|e| e.kv.mod_revision)
            .collect::<Vec<_>>(),
        vec![r1, r2, r3]
    );
    let zero_seen: Vec<i64> = zero_events.into_iter().map(|e| e.kv.mod_revision).collect();
    assert_eq!(zero_seen, vec![r3]);
    assert!(zero_seen.iter().all(|&rev| rev > created_rev));
    publisher.abort();
}

#[tokio::test]
async fn test_watch_same_revision_pagination() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig {
        page_bytes: 1,
        sync_bucket_page: 2,
        recent_max_pages: 0,
        recent_bytes: 0,
        broadcast_capacity: 4,
        ..WatchConfig::default()
    })
    .await;
    let same_bucket = super::keys_in_bucket("/registry/pods/multi-page/b0-", 0, 8);
    let items: Vec<(&[u8], &[u8])> = same_bucket
        .iter()
        .enumerate()
        .map(|(i, k)| {
            (
                k.as_slice(),
                if i % 2 == 0 {
                    b"v0".as_slice()
                } else {
                    b"v1".as_slice()
                },
            )
        })
        .collect();
    let r_multi = write_multi_put(&store, &items).await;
    let r_next = store
        .cas_txn(put_txn(b"/registry/pods/multi-page/next", b"v8", 0))
        .await
        .unwrap()
        .revision;

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(r_next))
        .await
        .unwrap();

    let (session, mut receiver) = watcher.stream_with_capacity(8).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/multi-page/")),
                prev_kv: false,
            },
            start_revision: r_multi,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = receiver.recv().await.unwrap().unwrap();

    let r_live = store
        .cas_txn(put_txn(b"/registry/pods/multi-page/live", b"v9", 0))
        .await
        .unwrap()
        .revision;
    let events = drain_events_until_progress(&session, &mut receiver, r_live, false).await;
    let seen: Vec<(i64, Vec<u8>)> = events
        .into_iter()
        .map(|e| (e.kv.mod_revision, e.kv.key.to_vec()))
        .collect();
    let mut expected: Vec<(i64, Vec<u8>)> = items
        .into_iter()
        .map(|(k, _)| (r_multi, k.to_vec()))
        .collect();
    expected.push((r_next, b"/registry/pods/multi-page/next".to_vec()));
    expected.push((r_live, b"/registry/pods/multi-page/live".to_vec()));
    assert_eq!(seen, expected);
    publisher.abort();
}
