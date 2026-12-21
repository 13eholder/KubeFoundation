// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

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
    cfg.watch.recent_bytes = 256;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/prog/";
    let end = prefix_end(prefix);

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create_with_progress(prefix, &end, 0, false, true))
        .await
        .unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let periodic1 = recv_watch(&mut rx).await;
    assert!(periodic1.events.is_empty());
    let p1_rev = periodic1.header.unwrap().revision;
    assert!(p1_rev >= created.header.unwrap().revision);

    let periodic2 = recv_watch(&mut rx).await;
    assert!(periodic2.events.is_empty());
    assert!(periodic2.header.unwrap().revision >= p1_rev);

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

    let payload = vec![b'z'; 512];
    let mut noise_rev = 0;
    for i in 0..6usize {
        let key = format!("/registry/pods/noise/k{i}");
        noise_rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
    }
    loop {
        let msg = recv_watch(&mut rx).await;
        assert!(msg.events.is_empty());
        assert_eq!(msg.watch_id, created.watch_id);
        if msg.header.unwrap().revision >= noise_rev {
            break;
        }
    }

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
async fn test_watch_shared_history_progress() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.recent_bytes = 1024;
    cfg.watch.event_queue = 1;
    cfg.mvcc.scan_batch = 2;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/shared/";
    let end = prefix_end(prefix);
    let mut expected = Vec::new();
    for i in 0..12 {
        let key = format!("/registry/pods/shared/{i}");
        expected.push(srv.cas_create(key.as_bytes(), &[i; 256]).await.unwrap());
    }

    let (tx, mut rx) = srv.watch_stream().await;
    let starts = [0, 1, 2, 3, 4, 5, 0, 1, 2, 10, 11, 12];
    for start in starts {
        tx.send(watch_create(
            prefix,
            &end,
            expected.get(start).copied().unwrap_or(0),
            false,
        ))
        .await
        .unwrap();
    }
    let mut watchers = std::collections::HashMap::new();
    while watchers.len() < starts.len() {
        let msg = recv_watch(&mut rx).await;
        assert!(!msg.canceled);
        if msg.created {
            let start = starts[watchers.len()];
            assert!(watchers.insert(msg.watch_id, start).is_none());
        } else {
            let next = watchers.get_mut(&msg.watch_id).unwrap();
            for event in msg.events {
                assert_eq!(event.kv.unwrap().mod_revision, expected[*next]);
                *next += 1;
            }
        }
    }
    let latest = srv
        .cas_create(b"/registry/pods/shared/live", b"live")
        .await
        .unwrap();
    expected.push(latest);
    tx.send(watch_progress()).await.unwrap();
    let mut confirmed = std::collections::HashSet::new();
    while confirmed.len() < watchers.len() {
        let msg = recv_watch(&mut rx).await;
        assert!(!msg.created && !msg.canceled);
        if msg.events.is_empty() {
            assert!(msg.header.unwrap().revision >= latest);
            for (&id, &next) in &watchers {
                if msg.watch_id == -1 || id == msg.watch_id {
                    assert_eq!(next, expected.len());
                    confirmed.insert(id);
                }
            }
        } else {
            let next = watchers.get_mut(&msg.watch_id).unwrap();
            for event in msg.events {
                assert_eq!(event.kv.unwrap().mod_revision, expected[*next]);
                *next += 1;
            }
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
async fn test_watch_session_capacity() {
    let srv = TestServer::start().await;
    let (tx, mut rx) = srv.watch_stream().await;
    let create = || watch_create(b"/registry/pods/capacity", b"", 0, false);
    let send = async {
        for _ in 0..1024 {
            tx.send(create()).await.unwrap();
        }
    };
    let receive = async {
        let first = recv_watch(&mut rx).await;
        assert!(first.created);
        for _ in 1..1024 {
            assert!(recv_watch(&mut rx).await.created);
        }
        first
    };
    let ((), first) = tokio::join!(send, receive);
    tx.send(watch_cancel(first.watch_id)).await.unwrap();
    tx.send(create()).await.unwrap();
    let canceled = recv_watch(&mut rx).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, first.watch_id);
    assert!(recv_watch(&mut rx).await.created);
    tx.send(create()).await.unwrap();
    let err = tokio::time::timeout(Duration::from_secs(5), rx.message())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message()
            .contains("watch session watcher limit exceeded")
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_failover_recovery() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 1;
    let prefix = b"/registry/pods/fo/";
    let end = prefix_end(prefix);

    let first = TestServer::start_with_config(cfg.clone()).await;
    let mut expected = Vec::new();
    for i in 0..20 {
        let key = format!("/registry/pods/fo/k{i}");
        expected.push(first.cas_create(key.as_bytes(), b"value").await.unwrap());
    }
    first.shutdown().await;

    let second = TestServer::start_with_config(cfg).await;
    let (tx, mut rx) = second.watch_stream().await;
    tx.send(watch_create(prefix, &end, expected[0], false))
        .await
        .unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let mut revs = Vec::new();
    while revs.len() < expected.len() {
        let msg = recv_watch(&mut rx).await;
        assert_eq!(msg.watch_id, created.watch_id);
        assert!(!msg.events.is_empty());
        for ev in msg.events {
            revs.push(ev.kv.unwrap().mod_revision);
        }
    }
    assert_eq!(revs, expected);
    drop(tx);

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

    srv.control.send(crate::Control::Drain).unwrap();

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

#[tokio::test]
async fn test_watch_recreate_after_compact() {
    let cfg = test_config(random_cluster());
    let srv = TestServer::start_with_config(cfg.clone()).await;
    let key = b"/registry/pods/recreate";
    let first = srv.cas_create(key, b"old").await.unwrap();
    assert!(srv.cas_delete(key, first).await.unwrap().succeeded);
    let recreated = srv.cas_create(key, b"").await.unwrap();
    assert!(
        srv.cas_update(key, recreated, b"new", 0)
            .await
            .unwrap()
            .succeeded
    );
    srv.compact(recreated, true).await.unwrap();
    srv.shutdown().await;

    let srv = TestServer::start_with_config(cfg).await;
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(key, b"", recreated, true))
        .await
        .unwrap();
    assert!(recv_watch(&mut rx).await.created);
    let mut events = Vec::new();
    while events.len() < 2 {
        let msg = recv_watch(&mut rx).await;
        assert!(!msg.canceled);
        events.extend(msg.events);
    }
    let created = events[0].kv.as_ref().unwrap();
    assert!(events[0].prev_kv.is_none());
    assert_eq!(created.version, 1);
    assert_eq!(created.create_revision, recreated);
    assert_eq!(created.mod_revision, recreated);
    assert!(created.value.is_empty());
    assert_eq!(events[1].prev_kv.as_ref(), Some(created));
    let updated = events[1].kv.as_ref().unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.create_revision, recreated);
    assert_eq!(updated.value, b"new".as_slice());
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_physical_compact_prev_kv() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.recent_bytes = 0;
    let srv = TestServer::start_with_config(cfg).await;

    let pkey = b"/registry/pods/phys-prev/k1";
    let pr0 = srv.cas_create(pkey, b"oldest-v0").await.unwrap();
    let previous: Vec<u8> = (0..300 * 1024 + 17).map(|i| (i % 251) as u8).collect();
    let pr1 = srv
        .cas_update(pkey, pr0, &previous, 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;
    let pr2 = srv
        .cas_update(pkey, pr1, b"new-v2", 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;

    srv.compact(pr2, true).await.unwrap();

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(pkey, b"", pr2, true)).await.unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let msg = recv_watch(&mut rx).await;
    assert!(!msg.canceled);
    assert_eq!(msg.events.len(), 1);
    let ev = &msg.events[0];
    let kv = ev.kv.as_ref().unwrap();
    let prev = ev.prev_kv.as_ref().unwrap();
    assert_eq!(kv.mod_revision, pr2);
    assert_eq!(kv.value, b"new-v2".as_slice());
    assert_eq!(prev.mod_revision, pr1);
    assert_eq!(prev.value, previous);

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_backlog_cancel_fairness() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.event_queue = 2;
    let srv = TestServer::start_with_config(cfg).await;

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
    let (tx, in_rx) = tokio::sync::mpsc::channel(8);
    let input = futures::stream::unfold(in_rx, |mut rx| async {
        rx.recv().await.map(|msg| (msg, rx))
    });
    let mut req = tonic::Request::new(input);
    req.metadata_mut()
        .insert("hasleader", "true".parse().unwrap());
    let mut rx = client.watch(req).await.unwrap().into_inner();

    let busy_prefix = b"/registry/pods/busy/";
    let busy_end = prefix_end(busy_prefix);
    tx.send(watch_create(busy_prefix, &busy_end, 0, false))
        .await
        .unwrap();
    let busy_watch = recv_watch(&mut rx).await;
    assert!(busy_watch.created);

    tx.send(watch_create(b"/registry/pods/idle/target", b"", 0, false))
        .await
        .unwrap();
    let target_watch = recv_watch(&mut rx).await;
    assert!(target_watch.created);

    let total_pages = 80usize;
    let payload = vec![b'x'; 8 * 1024];
    let mut first_rev = 0;
    for idx in 0..total_pages {
        let key = format!("/registry/pods/busy/k{idx:04}");
        let rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
        if idx == 0 {
            first_rev = rev;
        }
    }

    tx.send(watch_cancel(target_watch.watch_id)).await.unwrap();
    tx.send(watch_progress()).await.unwrap();

    let mut busy_events = 0usize;
    let mut busy_before_cancel = None;
    let mut saw_canceled = false;
    let mut saw_progress = false;
    while busy_events < total_pages || !saw_canceled || !saw_progress {
        let msg = recv_watch(&mut rx).await;
        if msg.watch_id == target_watch.watch_id && msg.canceled {
            saw_canceled = true;
            busy_before_cancel = Some(busy_events);
        } else if msg.watch_id == -1 && msg.events.is_empty() && !msg.created && !msg.canceled {
            saw_progress = true;
        } else if msg.watch_id == busy_watch.watch_id {
            busy_events += msg.events.len();
        }
    }

    assert!(busy_before_cancel.unwrap() < 16);
    assert_eq!(busy_events, total_pages);

    tx.send(watch_create(b"/registry/pods/idle/target2", b"", 0, false))
        .await
        .unwrap();
    let idle_watch = recv_watch(&mut rx).await;
    assert!(idle_watch.created);

    tx.send(watch_create(busy_prefix, &busy_end, first_rev, false))
        .await
        .unwrap();
    let replay_watch = recv_watch(&mut rx).await;
    assert!(replay_watch.created);

    tokio::time::sleep(Duration::from_millis(50)).await;
    tx.send(watch_cancel(idle_watch.watch_id)).await.unwrap();
    tx.send(watch_cancel(replay_watch.watch_id)).await.unwrap();

    let mut replay_events = 0usize;
    let mut saw_idle_canceled = false;
    let mut saw_replay_canceled = false;
    while !(saw_idle_canceled && saw_replay_canceled) {
        let msg = recv_watch(&mut rx).await;
        if msg.watch_id == idle_watch.watch_id && msg.canceled {
            saw_idle_canceled = true;
        } else if msg.watch_id == replay_watch.watch_id && msg.canceled {
            saw_replay_canceled = true;
        } else if msg.watch_id == replay_watch.watch_id {
            replay_events += msg.events.len();
        }
    }
    assert!(replay_events < 16);

    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_history_projection() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.recent_bytes = 0;
    let srv = TestServer::start_with_config(cfg).await;
    let key = b"/registry/pods/filtered/key";
    let initial = srv.cas_create(key, b"old").await.unwrap();
    let start = srv
        .cas_create(b"/registry/pods/filtered/other", b"outside")
        .await
        .unwrap();
    let updated = srv
        .cas_update(key, initial, b"new", 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;
    let deleted = srv
        .cas_delete(key, updated)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;

    for prev in [false, true] {
        let (tx, mut rx) = srv.watch_stream().await;
        tx.send(watch_create(key, b"", start, prev)).await.unwrap();
        assert!(recv_watch(&mut rx).await.created);
        tx.send(watch_progress()).await.unwrap();
        let mut events = Vec::new();
        loop {
            let msg = recv_watch(&mut rx).await;
            assert!(!msg.canceled);
            if msg.events.is_empty() {
                assert!(msg.header.unwrap().revision >= deleted);
                break;
            }
            events.extend(msg.events);
        }
        assert_eq!(events.len(), 2);
        for (event, revision, old) in [
            (&events[0], updated, initial),
            (&events[1], deleted, updated),
        ] {
            let kv = event.kv.as_ref().unwrap();
            assert_eq!(kv.key.as_ref(), key);
            assert_eq!(kv.mod_revision, revision);
            assert_eq!(
                event.prev_kv.as_ref().map(|kv| kv.mod_revision),
                prev.then_some(old)
            );
        }
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_interleaved_history() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.recent_bytes = 0;
    cfg.mvcc.value_cache_bytes = 1;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/history/";
    let keys = [b"/registry/pods/history/a", b"/registry/pods/history/b"];
    let mut last = [0; 2];
    let mut expected = Vec::new();
    for i in 0..36 {
        let idx = i % 2;
        let key = keys[idx];
        let len = match i {
            0 | 32 => 0,
            1 | 29 => 65_024,
            2 | 31 => 65_025,
            33..=35 => 350 * 1024,
            _ => 64,
        };
        let value = vec![i as u8; len];
        let revision = if last[idx] == 0 {
            srv.cas_create(key, &value).await.unwrap()
        } else {
            let res = srv.cas_update(key, last[idx], &value, 0).await.unwrap();
            assert!(res.succeeded);
            res.header.unwrap().revision
        };
        last[idx] = revision;
        expected.push((idx, revision, value));
    }
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(
        prefix,
        &prefix_end(prefix),
        expected[0].1,
        true,
    ))
    .await
    .unwrap();
    assert!(recv_watch(&mut rx).await.created);
    tx.send(watch_progress()).await.unwrap();
    let mut previous = [None, None];
    let mut expected = expected.into_iter();
    loop {
        let msg = recv_watch(&mut rx).await;
        assert!(!msg.canceled);
        if msg.events.is_empty() {
            assert!(msg.header.unwrap().revision >= last[1]);
            break;
        }
        for event in msg.events {
            let (idx, revision, value) = expected.next().expect("unexpected event");
            let kv = event.kv.unwrap();
            assert_eq!(kv.key.as_ref(), keys[idx]);
            assert_eq!(kv.mod_revision, revision);
            assert_eq!(kv.value, value);
            assert_eq!(event.prev_kv, previous[idx]);
            previous[idx] = Some(kv);
        }
    }
    assert!(expected.next().is_none());
    srv.shutdown().await;
}
