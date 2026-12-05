use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{RangeRequest, WatchCreateRequest, WatchRequest};
use tonic::Code;

use crate::{
    TestServer, prefix_end, random_cluster, recv_watch, test_config, watch_cancel, watch_create,
    watch_create_with_progress, watch_progress,
};

#[tokio::test]
async fn test_watch_crud_filters_and_invalid_create() {
    let srv = TestServer::start().await;
    let (tx, mut rx) = srv.watch_stream().await;

    tx.send(watch_create(b"/registry/pods/a", b"", 0, true))
        .await
        .unwrap();
    let created_a = recv_watch(&mut rx).await;
    assert!(created_a.created);
    let id_a = created_a.watch_id;

    tx.send(watch_create(
        b"/registry/pods/",
        &prefix_end(b"/registry/pods/"),
        0,
        false,
    ))
    .await
    .unwrap();
    let created_prefix = recv_watch(&mut rx).await;
    assert!(created_prefix.created);
    let id_prefix = created_prefix.watch_id;
    assert_ne!(id_a, id_prefix);

    let r1 = srv.cas_create(b"/registry/pods/a", b"v1").await.unwrap();
    let r2 = srv
        .cas_update(b"/registry/pods/a", r1, b"v2", 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;

    let mut got_a_prev = false;
    let mut got_prefix_no_prev = false;
    while !(got_a_prev && got_prefix_no_prev) {
        let msg = recv_watch(&mut rx).await;
        for ev in msg.events {
            let kv = ev.kv.unwrap();
            if kv.mod_revision == r2 {
                if msg.watch_id == id_a {
                    assert_eq!(ev.prev_kv.unwrap().value, b"v1".as_slice());
                    got_a_prev = true;
                } else if msg.watch_id == id_prefix {
                    assert!(ev.prev_kv.is_none());
                    got_prefix_no_prev = true;
                }
            }
        }
    }

    tx.send(watch_cancel(id_a)).await.unwrap();
    let canceled = recv_watch(&mut rx).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, id_a);

    tx.send(watch_cancel(id_a)).await.unwrap();
    let r3 = srv
        .cas_update(b"/registry/pods/a", r2, b"v3", 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;
    loop {
        let msg = recv_watch(&mut rx).await;
        assert_ne!(msg.watch_id, id_a);
        if msg
            .events
            .iter()
            .any(|ev| ev.kv.as_ref().unwrap().mod_revision == r3)
        {
            assert_eq!(msg.watch_id, id_prefix);
            break;
        }
    }

    for bad_req in [
        WatchCreateRequest {
            key: Bytes::new(),
            ..Default::default()
        },
        WatchCreateRequest {
            key: Bytes::from_static(b"/k"),
            start_revision: -1,
            ..Default::default()
        },
        WatchCreateRequest {
            key: Bytes::from_static(b"/k"),
            fragment: true,
            ..Default::default()
        },
        WatchCreateRequest {
            key: Bytes::from_static(b"/k"),
            filters: vec![1],
            ..Default::default()
        },
    ] {
        let (bad_tx, mut bad_rx) = srv.watch_stream().await;
        bad_tx
            .send(WatchRequest {
                request_union: Some(RequestUnion::CreateRequest(bad_req)),
            })
            .await
            .unwrap();
        let err = tokio::time::timeout(Duration::from_secs(5), bad_rx.message())
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            err.code(),
            Code::InvalidArgument | Code::Unimplemented
        ));
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_list_handoff_and_order() {
    let srv = TestServer::start().await;
    let prefix = b"/registry/pods/handoff/";
    let end = prefix_end(prefix);

    let r1 = srv
        .cas_create(b"/registry/pods/handoff/p0", b"v0")
        .await
        .unwrap();
    let list = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let list_rev = list.header.unwrap().revision;
    assert!(list_rev >= r1);
    assert_eq!(list.kvs.len(), 1);

    let mut expected_revs = Vec::new();
    for i in 1..=12usize {
        let key = format!("/registry/pods/handoff/p{i:02}");
        let rev = srv.cas_create(key.as_bytes(), b"v").await.unwrap();
        expected_revs.push(rev);
    }

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(prefix, &end, list_rev + 1, false))
        .await
        .unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let mut seen_revs = Vec::new();
    while seen_revs.len() < expected_revs.len() {
        let msg = recv_watch(&mut rx).await;
        for ev in msg.events {
            seen_revs.push(ev.kv.unwrap().mod_revision);
        }
    }
    assert_eq!(seen_revs, expected_revs);

    let r_live = srv
        .cas_create(b"/registry/pods/handoff/live", b"now")
        .await
        .unwrap();
    loop {
        let msg = recv_watch(&mut rx).await;
        if let Some(ev) = msg.events.into_iter().next() {
            assert_eq!(ev.kv.unwrap().mod_revision, r_live);
            break;
        }
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_compact_boundary_and_idle() {
    let srv = TestServer::start().await;
    let prefix = b"/registry/pods/cmp/";
    let end = prefix_end(prefix);

    let r1 = srv
        .cas_create(b"/registry/pods/cmp/k1", b"v1")
        .await
        .unwrap();
    let r2 = srv
        .cas_create(b"/registry/pods/cmp/k2", b"v2")
        .await
        .unwrap();
    let r3 = srv
        .cas_create(b"/registry/pods/cmp/k3", b"v3")
        .await
        .unwrap();

    let (idle_tx, mut idle_rx) = srv.watch_stream().await;
    idle_tx
        .send(watch_create(prefix, &end, 0, false))
        .await
        .unwrap();
    let idle_created = recv_watch(&mut idle_rx).await;
    assert!(idle_created.created);

    srv.compact(r2, false).await.unwrap();

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(prefix, &end, r1, false))
        .await
        .unwrap();
    let created_old = recv_watch(&mut rx).await;
    assert!(created_old.created);
    let canceled = recv_watch(&mut rx).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.compact_revision, r2);

    tx.send(watch_create(prefix, &end, r2, false))
        .await
        .unwrap();
    let ok_at_compact = recv_watch(&mut rx).await;
    assert!(ok_at_compact.created);
    let mut revs = Vec::new();
    while revs.len() < 2 {
        let msg = recv_watch(&mut rx).await;
        for ev in msg.events {
            revs.push(ev.kv.unwrap().mod_revision);
        }
    }
    assert_eq!(revs, vec![r2, r3]);

    let r4 = srv
        .cas_create(b"/registry/pods/cmp/k4", b"v4")
        .await
        .unwrap();
    loop {
        let msg = recv_watch(&mut idle_rx).await;
        assert!(!msg.canceled);
        if let Some(ev) = msg.events.into_iter().next() {
            assert_eq!(ev.kv.unwrap().mod_revision, r4);
            break;
        }
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_progress() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.progress_interval_ms = 100;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/prog/";
    let end = prefix_end(prefix);

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create_with_progress(prefix, &end, 0, false, true))
        .await
        .unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let periodic = recv_watch(&mut rx).await;
    assert!(periodic.events.is_empty());
    assert!(periodic.header.unwrap().revision >= created.header.unwrap().revision);

    let future_start = i64::MAX / 2;
    tx.send(watch_create_with_progress(
        b"/registry/pods/future/",
        &prefix_end(b"/registry/pods/future/"),
        future_start,
        false,
        true,
    ))
    .await
    .unwrap();
    let future_created = recv_watch(&mut rx).await;
    assert!(future_created.created);

    let r1 = srv
        .cas_create(b"/registry/pods/prog/k1", b"v1")
        .await
        .unwrap();
    tx.send(watch_progress()).await.unwrap();

    let mut saw_event = false;
    loop {
        let msg = recv_watch(&mut rx).await;
        if !msg.events.is_empty() {
            if msg
                .events
                .iter()
                .any(|ev| ev.kv.as_ref().unwrap().mod_revision == r1)
            {
                saw_event = true;
            }
            continue;
        }
        let rev = msg.header.unwrap().revision;
        if rev >= r1 {
            assert!(saw_event);
            assert_eq!(msg.watch_id, created.watch_id);
            break;
        }
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_backpressure_lagged_and_half_close() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.event_queue = 2;
    cfg.watch.recent_bytes = 256;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/lag/";
    let end = prefix_end(prefix);

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(prefix, &end, 0, false)).await.unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let mut expected = Vec::new();
    let payload = vec![b'x'; 512];
    for i in 0..20usize {
        let key = format!("/registry/pods/lag/k{i:02}");
        let rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
        expected.push(rev);
    }

    let mut got = Vec::new();
    while got.len() < expected.len() {
        let msg = recv_watch(&mut rx).await;
        assert!(!msg.canceled);
        for ev in msg.events {
            got.push(ev.kv.unwrap().mod_revision);
        }
    }
    assert_eq!(got, expected);

    drop(tx);
    let r_after = srv
        .cas_create(b"/registry/pods/lag/after", b"ok")
        .await
        .unwrap();
    loop {
        let msg = recv_watch(&mut rx).await;
        if let Some(ev) = msg.events.into_iter().next() {
            assert_eq!(ev.kv.unwrap().mod_revision, r_after);
            break;
        }
    }

    let (empty_tx, mut empty_rx) = srv.watch_stream().await;
    drop(empty_tx);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), empty_rx.message())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_lagged_compacted() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.event_queue = 1;
    cfg.watch.page_bytes = 16 * 1024;
    cfg.watch.publish_buffer_bytes = 64 * 1024;
    cfg.watch.recent_bytes = 64;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/lagcmp/";
    let end = prefix_end(prefix);

    let slow_channel = tonic::transport::Endpoint::from_shared(srv.endpoint.clone())
        .unwrap()
        .http2_adaptive_window(false)
        .initial_stream_window_size(16 * 1024)
        .initial_connection_window_size(16 * 1024)
        .connect()
        .await
        .unwrap();
    let mut client =
        kubefoundation_proto::etcdserverpb::watch_client::WatchClient::new(slow_channel);
    let (tx, in_rx) = tokio::sync::mpsc::channel(4);
    let input = futures::stream::unfold(in_rx, |mut rx| async {
        rx.recv().await.map(|msg| (msg, rx))
    });
    let mut req = tonic::Request::new(input);
    req.metadata_mut()
        .insert("hasleader", "true".parse().unwrap());
    let mut rx = client.watch(req).await.unwrap().into_inner();

    tx.send(watch_create(prefix, &end, 0, false)).await.unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let payload = vec![b'y'; 16 * 1024];
    let mut last_rev = 0;
    for i in 0..16usize {
        let key = format!("/registry/pods/lagcmp/k{i:02}");
        last_rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    srv.compact(last_rev, false).await.unwrap();

    loop {
        let msg = recv_watch(&mut rx).await;
        if msg.canceled {
            assert_eq!(msg.compact_revision, last_rev);
            break;
        }
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_failover_recovery() {
    let cluster_id = random_cluster();
    let cfg = test_config(cluster_id);
    let prefix = b"/registry/pods/fo/";
    let end = prefix_end(prefix);

    let first = TestServer::start_with_config(cfg.clone()).await;
    let r1 = first
        .cas_create(b"/registry/pods/fo/k1", b"v1")
        .await
        .unwrap();
    let r2 = first
        .cas_create(b"/registry/pods/fo/k2", b"v2")
        .await
        .unwrap();
    first.shutdown().await;

    let second = TestServer::start_with_config(cfg).await;
    let (tx, mut rx) = second.watch_stream().await;
    tx.send(watch_create(prefix, &end, r1, false))
        .await
        .unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let mut revs = Vec::new();
    while revs.len() < 2 {
        let msg = recv_watch(&mut rx).await;
        for ev in msg.events {
            revs.push(ev.kv.unwrap().mod_revision);
        }
    }
    assert_eq!(revs, vec![r1, r2]);

    second.shutdown().await;
}

#[tokio::test]
async fn test_watch_drain() {
    let srv = TestServer::start().await;
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(b"/registry/pods/d1", b"", 0, false))
        .await
        .unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    srv.backend.as_ref().unwrap().start_drain();

    let err = tokio::time::timeout(Duration::from_secs(5), rx.message())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);

    let rev = srv
        .cas_create(b"/registry/pods/d1", b"still-writable")
        .await
        .unwrap();
    assert!(rev > 0);
    let (_, kv) = srv.get(b"/registry/pods/d1", 0).await.unwrap();
    assert_eq!(kv.unwrap().value, b"still-writable".as_slice());

    srv.shutdown().await;
}
