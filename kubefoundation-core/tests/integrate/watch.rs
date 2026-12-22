// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{RangeRequest, WatchCreateRequest, WatchRequest};
use tonic::Code;

use crate::{
    Control, TestServer, WatchRx, assert_progress, created_kv, delete_event,
    events_through_progress, prefix_end, put_event, random_cluster, recv_watch, test_config,
    watch_cancel, watch_create, watch_create_with_progress, watch_id, watch_progress,
};
use kubefoundation_proto::mvccpb::{Event, KeyValue};

fn assert_cancel(msg: &kubefoundation_proto::etcdserverpb::WatchResponse, id: i64, compact: i64) {
    assert!(msg.canceled);
    assert_eq!(msg.watch_id, id);
    assert_eq!(msg.compact_revision, compact);
}

#[tokio::test]
async fn test_watch_point_and_prefix() {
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
    let other = b"/registry/pods/b";
    let r3 = srv.cas_create(other, b"other").await.unwrap();
    let initial = created_kv(b"/registry/pods/a", b"v1", r1);
    let updated = KeyValue {
        create_revision: r1,
        version: 2,
        ..created_kv(b"/registry/pods/a", b"v2", r2)
    };
    tx.send(watch_progress()).await.unwrap();

    let mut point = Vec::new();
    let mut prefix = Vec::new();
    loop {
        let msg = recv_watch(&mut rx).await;
        if msg.events.is_empty() {
            assert_progress(&msg, -1, r3);
            break;
        }
        if msg.watch_id == id_a {
            point.extend(msg.events)
        } else {
            assert_eq!(msg.watch_id, id_prefix);
            prefix.extend(msg.events);
        }
    }
    assert_eq!(
        point,
        [
            put_event(initial.clone(), None),
            put_event(updated.clone(), Some(initial.clone()))
        ]
    );
    assert_eq!(
        prefix,
        [
            put_event(initial, None),
            put_event(updated, None),
            put_event(created_kv(other, b"other", r3), None)
        ]
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_repeated_cancel() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/cancel";
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(key, b"", 0, false)).await.unwrap();
    let canceled = watch_id(&mut rx).await;
    tx.send(watch_create(key, b"", 0, false)).await.unwrap();
    let active = watch_id(&mut rx).await;
    assert_ne!(active, canceled);

    tx.send(watch_cancel(canceled)).await.unwrap();
    assert_cancel(&recv_watch(&mut rx).await, canceled, 0);
    tx.send(watch_cancel(canceled)).await.unwrap();
    let r = srv.cas_create(key, b"active").await.unwrap();

    let events = events_through_progress(&tx, &mut rx, active, r).await;
    assert_eq!(events, [put_event(created_kv(key, b"active", r), None)]);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_invalid_create() {
    let srv = TestServer::start().await;
    let valid = WatchCreateRequest {
        key: Bytes::from_static(b"/k"),
        ..Default::default()
    };
    let unsupported = "etcdserver: unsupported request: custom watch IDs, filters and fragmentation are not supported";
    for (bad_req, code, message) in [
        (
            WatchCreateRequest::default(),
            Code::InvalidArgument,
            "etcdserver: invalid request: key is not provided",
        ),
        (
            WatchCreateRequest {
                start_revision: -1,
                ..valid.clone()
            },
            Code::InvalidArgument,
            "etcdserver: invalid request: start revision must not be negative",
        ),
        (
            WatchCreateRequest {
                watch_id: 5,
                ..valid.clone()
            },
            Code::Unimplemented,
            unsupported,
        ),
        (
            WatchCreateRequest {
                fragment: true,
                ..valid.clone()
            },
            Code::Unimplemented,
            unsupported,
        ),
        (
            WatchCreateRequest {
                filters: vec![1],
                ..valid
            },
            Code::Unimplemented,
            unsupported,
        ),
    ] {
        let (bad_tx, mut bad_rx) = srv.watch_stream().await;
        bad_tx
            .send(WatchRequest {
                request_union: Some(RequestUnion::CreateRequest(bad_req)),
            })
            .await
            .unwrap();
        let err = bad_rx.message().await.unwrap_err();
        assert_eq!(err.code(), code);
        assert_eq!(err.message(), message);
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn test_list_watch_handoff() {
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
    let id = watch_id(&mut rx).await;
    let events = events_through_progress(&tx, &mut rx, id, *expected_revs.last().unwrap()).await;
    let seen: Vec<_> = events
        .iter()
        .map(|ev| ev.kv.as_ref().unwrap().mod_revision)
        .collect();
    assert_eq!(seen, expected_revs);

    let r_live = srv
        .cas_create(b"/registry/pods/handoff/live", b"now")
        .await
        .unwrap();
    let live = events_through_progress(&tx, &mut rx, id, r_live).await;
    assert_eq!(
        live,
        [put_event(
            created_kv(b"/registry/pods/handoff/live", b"now", r_live),
            None
        )]
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_compact_boundary() {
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

    srv.compact(r2, false).await.unwrap();

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(prefix, &end, r1, false))
        .await
        .unwrap();
    let created_old = recv_watch(&mut rx).await;
    assert!(created_old.created);
    assert_cancel(&recv_watch(&mut rx).await, created_old.watch_id, r2);
    tx.send(watch_create(prefix, &end, r2, false))
        .await
        .unwrap();
    let id = watch_id(&mut rx).await;
    let events = events_through_progress(&tx, &mut rx, id, r3).await;
    assert_eq!(
        events,
        [
            put_event(created_kv(b"/registry/pods/cmp/k2", b"v2", r2), None),
            put_event(created_kv(b"/registry/pods/cmp/k3", b"v3", r3), None)
        ]
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_idle_during_compact() {
    let srv = TestServer::start().await;
    let prefix = b"/registry/pods/cmp/";
    let end = prefix_end(prefix);
    let revision = srv
        .cas_create(b"/registry/pods/cmp/existing", b"old")
        .await
        .unwrap();
    let (idle_tx, mut idle_rx) = srv.watch_stream().await;
    idle_tx
        .send(watch_create(prefix, &end, 0, false))
        .await
        .unwrap();
    let idle_created = recv_watch(&mut idle_rx).await;
    assert!(idle_created.created);
    srv.compact(revision, false).await.unwrap();
    let r4 = srv
        .cas_create(b"/registry/pods/cmp/k4", b"v4")
        .await
        .unwrap();
    let events = events_through_progress(&idle_tx, &mut idle_rx, idle_created.watch_id, r4).await;
    assert_eq!(
        events,
        [put_event(
            created_kv(b"/registry/pods/cmp/k4", b"v4", r4),
            None
        )]
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_periodic_progress() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.progress_interval_ms = 100;
    cfg.watch.recent_bytes = 256;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/prog/";
    let end = prefix_end(prefix);

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create_with_progress(
        b"/future",
        b"",
        i64::MAX / 2,
        false,
        true,
    ))
    .await
    .unwrap();
    let future = watch_id(&mut rx).await;
    tx.send(watch_create_with_progress(prefix, &end, 0, false, true))
        .await
        .unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);
    assert_ne!(created.watch_id, future);
    let mut last = created.header.unwrap().revision;
    for _ in 0..2 {
        last = assert_progress(&recv_watch(&mut rx).await, created.watch_id, last);
    }
    let payload = vec![b'z'; 512];
    let mut noise_rev = 0;
    for i in 0..6usize {
        let key = format!("/registry/pods/noise/k{i}");
        noise_rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
    }
    while last < noise_rev {
        last = assert_progress(&recv_watch(&mut rx).await, created.watch_id, last);
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_manual_progress_broadcast() {
    let srv = TestServer::start().await;
    let (tx, mut rx) = srv.watch_stream().await;
    let key = b"/registry/pods/broadcast";
    let mut waiting = std::collections::HashSet::new();
    for _ in 0..2 {
        tx.send(watch_create(key, b"", 0, false)).await.unwrap();
        assert!(waiting.insert(watch_id(&mut rx).await));
    }

    let rev = srv.cas_create(key, b"v").await.unwrap();
    tx.send(watch_progress()).await.unwrap();

    while !waiting.is_empty() {
        let msg = recv_watch(&mut rx).await;
        assert!(waiting.remove(&msg.watch_id));
        assert_eq!(msg.events, [put_event(created_kv(key, b"v", rev), None)]);
    }
    assert_progress(&recv_watch(&mut rx).await, -1, rev);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_manual_progress_without_matching_history() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.recent_bytes = 0;
    cfg.mvcc.scan_batch = 2;
    let srv = TestServer::start_with_config(cfg).await;
    let backlog = fill_backlog(&srv, 1).await;
    let start = backlog[0].kv.as_ref().unwrap().mod_revision;
    let prefix = b"/registry/pods/idle/";

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(prefix, &prefix_end(prefix), start, false))
        .await
        .unwrap();
    tx.send(watch_progress()).await.unwrap();

    let created = recv_watch(&mut rx).await;
    assert!(created.created);
    let current = created.header.unwrap().revision;
    assert!(current >= backlog.last().unwrap().kv.as_ref().unwrap().mod_revision);
    // If only matching events release deferred progress, an idle watch waits forever.
    // https://github.com/etcd-io/etcd/issues/17507
    assert_progress(&recv_watch(&mut rx).await, -1, current);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_manual_progress_with_future_start() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/progress";
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(key, b"", 0, false)).await.unwrap();
    let active = watch_id(&mut rx).await;
    tx.send(watch_create(key, b"", i64::MAX / 2, false))
        .await
        .unwrap();
    let future = watch_id(&mut rx).await;
    assert_ne!(active, future);

    let rev = srv.cas_create(key, b"v").await.unwrap();
    tx.send(watch_progress()).await.unwrap();

    let msg = recv_watch(&mut rx).await;
    assert_eq!(msg.watch_id, active);
    assert_eq!(msg.events, [put_event(created_kv(key, b"v", rev), None)]);
    assert_progress(&recv_watch(&mut rx).await, active, rev);
    tx.send(watch_cancel(future)).await.unwrap();
    assert_cancel(&recv_watch(&mut rx).await, future, 0);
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
                    // A separate control queue can let manual progress overtake watch events.
                    // https://github.com/etcd-io/etcd/issues/15220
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
async fn test_watch_slow_consumer_replay() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.event_queue = 2;
    cfg.watch.recent_bytes = 0;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/lag/";
    let end = prefix_end(prefix);

    let (tx, mut rx) = srv.slow_watch_stream().await;
    tx.send(watch_create(prefix, &end, 0, false)).await.unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let mut expected = Vec::new();
    let payload = vec![b'x'; 32 * 1024];
    for i in 0..20usize {
        let key = format!("/registry/pods/lag/k{i:02}");
        let rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
        expected.push(put_event(created_kv(key.as_bytes(), &payload, rev), None));
    }
    let last = expected.last().unwrap().kv.as_ref().unwrap().mod_revision;
    let events = events_through_progress(&tx, &mut rx, created.watch_id, last).await;
    assert_eq!(events, expected);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_half_close_active() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/lag/after";
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(key, b"", 0, false)).await.unwrap();
    let id = watch_id(&mut rx).await;

    drop(tx);
    let rev = srv.cas_create(key, b"ok").await.unwrap();

    let msg = recv_watch(&mut rx).await;
    assert_eq!(msg.watch_id, id);
    assert_eq!(msg.events, [put_event(created_kv(key, b"ok", rev), None)]);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_half_close_empty() {
    let srv = TestServer::start().await;
    let (empty_tx, mut empty_rx) = srv.watch_stream().await;
    drop(empty_tx);
    assert!(empty_rx.message().await.unwrap().is_none());
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_slow_consumer_compaction() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.event_queue = 1;
    cfg.watch.recent_bytes = 64;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/lagcmp/";
    let end = prefix_end(prefix);

    let (tx, mut rx) = srv.slow_watch_stream().await;
    let (sync_tx, mut sync_rx) = srv.watch_stream().await;
    sync_tx
        .send(watch_create(b"/outside", b"", 0, false))
        .await
        .unwrap();
    let sync_id = watch_id(&mut sync_rx).await;
    tx.send(watch_create(prefix, &end, 0, false)).await.unwrap();
    let created = recv_watch(&mut rx).await;
    assert!(created.created);

    let payload = vec![b'y'; 32 * 1024];
    let mut last_rev = 0;
    for i in 0..32usize {
        let key = format!("/registry/pods/lagcmp/k{i:02}");
        last_rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
    }
    assert!(
        events_through_progress(&sync_tx, &mut sync_rx, sync_id, last_rev)
            .await
            .is_empty()
    );
    srv.compact(last_rev, false).await.unwrap();

    loop {
        let msg = recv_watch(&mut rx).await;
        assert_eq!(msg.watch_id, created.watch_id);
        if msg.canceled {
            assert_cancel(&msg, created.watch_id, last_rev);
            break;
        }
        assert!(!msg.events.is_empty());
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
async fn test_watch_history_after_restart() {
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
    let id = watch_id(&mut rx).await;
    let events = events_through_progress(&tx, &mut rx, id, *expected.last().unwrap()).await;
    let revs: Vec<_> = events
        .into_iter()
        .map(|ev| ev.kv.unwrap().mod_revision)
        .collect();
    assert_eq!(revs, expected);
    drop(tx);

    second.shutdown().await;
}

async fn assert_no_leader(rx: &mut WatchRx) {
    let error = rx.message().await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "etcdserver: no leader");
}

async fn assert_resume_after_failover(from_progress: bool) {
    let mut cfg = test_config(random_cluster());
    cfg.watch.recent_bytes = 0;
    let first = TestServer::start_with_config(cfg.clone()).await;
    let key = b"/registry/pods/resume";
    let (tx, mut rx) = first.watch_stream().await;
    tx.send(watch_create(key, b"", 0, true)).await.unwrap();
    let id = watch_id(&mut rx).await;
    let rev = first.cas_create(key, b"initial").await.unwrap();
    let initial = created_kv(key, b"initial", rev);
    let ack = recv_watch(&mut rx).await;
    assert_eq!(ack.watch_id, id);
    assert_eq!(ack.events, [put_event(initial.clone(), None)]);
    let confirmed = if from_progress {
        let noise = first.cas_create(b"/other", b"noise").await.unwrap();
        tx.send(watch_progress()).await.unwrap();
        assert_progress(&recv_watch(&mut rx).await, -1, noise)
    } else {
        ack.events[0].kv.as_ref().unwrap().mod_revision
    };
    first.shutdown().await;
    assert_no_leader(&mut rx).await;

    let second = TestServer::start_with_config(cfg).await;
    let update = second.cas_update(key, rev, b"gap", 0).await.unwrap();
    assert!(update.succeeded);
    let gap = update.header.unwrap().revision;
    assert!(gap > confirmed);
    let deleted = second.cas_delete(key, gap).await.unwrap();
    assert!(deleted.succeeded);
    let end = deleted.header.unwrap().revision;
    let (tx, mut rx) = second.watch_stream().await;
    tx.send(watch_create(key, b"", confirmed + 1, true))
        .await
        .unwrap();
    let id = watch_id(&mut rx).await;

    let history = events_through_progress(&tx, &mut rx, id, end).await;
    let updated = KeyValue {
        version: 2,
        create_revision: rev,
        ..created_kv(key, b"gap", gap)
    };
    assert_eq!(
        history,
        [
            put_event(updated.clone(), Some(initial)),
            delete_event(key, end, Some(updated))
        ]
    );
    let live = second.cas_create(key, b"live").await.unwrap();
    let events = events_through_progress(&tx, &mut rx, id, live).await;
    assert_eq!(events, [put_event(created_kv(key, b"live", live), None)]);
    second.shutdown().await;
}

#[tokio::test]
async fn test_watch_resume_from_event() {
    assert_resume_after_failover(false).await;
}

#[tokio::test]
async fn test_watch_resume_from_progress() {
    assert_resume_after_failover(true).await;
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

    srv.command(Control::Drain).await;

    assert_no_leader(&mut rx).await;
    let error = srv.try_watch(srv.channel.clone()).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "etcdserver: no leader");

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
async fn test_watch_replay_from_recreation() {
    let cfg = test_config(random_cluster());
    let srv = TestServer::start_with_config(cfg.clone()).await;
    let key = b"/registry/pods/recreate";
    let first = srv.cas_create(key, b"old").await.unwrap();
    assert!(srv.cas_delete(key, first).await.unwrap().succeeded);
    let recreated = srv.cas_create(key, b"").await.unwrap();
    let update = srv.cas_update(key, recreated, b"new", 0).await.unwrap();
    assert!(update.succeeded);
    srv.compact(recreated, true).await.unwrap();
    srv.shutdown().await;

    let srv = TestServer::start_with_config(cfg).await;
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(key, b"", recreated, true))
        .await
        .unwrap();
    let id = watch_id(&mut rx).await;
    let last = update.header.unwrap().revision;
    let events = events_through_progress(&tx, &mut rx, id, last).await;
    let created = created_kv(key, b"", recreated);
    let updated = KeyValue {
        version: 2,
        create_revision: recreated,
        ..created_kv(key, b"new", last)
    };
    assert_eq!(
        events,
        [
            put_event(created.clone(), None),
            put_event(updated, Some(created))
        ]
    );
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
    assert_eq!(msg.watch_id, created.watch_id);
    assert_eq!(msg.events.len(), 1);
    let ev = &msg.events[0];
    assert_eq!(
        ev.r#type,
        kubefoundation_proto::mvccpb::event::EventType::Put as i32
    );
    let kv = ev.kv.as_ref().unwrap();
    let prev = ev.prev_kv.as_ref().unwrap();
    assert_eq!(kv.mod_revision, pr2);
    assert_eq!(kv.value, b"new-v2".as_slice());
    assert_eq!(prev.mod_revision, pr1);
    assert_eq!(prev.value, previous);

    srv.shutdown().await;
}

const BUSY: &[u8] = b"/registry/pods/busy/";

async fn fill_backlog(srv: &TestServer, size: usize) -> Vec<Event> {
    let payload = vec![b'x'; size];
    let mut expected = Vec::new();
    for idx in 0..80 {
        let key = format!("/registry/pods/busy/k{idx:04}");
        let rev = srv.cas_create(key.as_bytes(), &payload).await.unwrap();
        expected.push(put_event(created_kv(key.as_bytes(), &payload, rev), None));
    }
    expected
}

#[tokio::test]
async fn test_watch_cancel_during_live_backlog() {
    let mut cfg = test_config(random_cluster());
    cfg.watch.event_queue = 2;
    let srv = TestServer::start_with_config(cfg).await;

    let (tx, mut rx) = srv.slow_watch_stream().await;
    tx.send(watch_create(BUSY, &prefix_end(BUSY), 0, false))
        .await
        .unwrap();
    let busy = watch_id(&mut rx).await;
    tx.send(watch_create(b"/target", b"", 0, false))
        .await
        .unwrap();
    let target = watch_id(&mut rx).await;
    let expected = fill_backlog(&srv, 16 * 1024).await;
    let first = recv_watch(&mut rx).await;
    assert_eq!(first.watch_id, busy);
    assert!(!first.events.is_empty());
    let mut events = first.events;

    tx.send(watch_cancel(target)).await.unwrap();

    loop {
        let msg = recv_watch(&mut rx).await;
        if msg.canceled {
            assert_cancel(&msg, target, 0);
            assert!(
                events.len() * 5 < expected.len(),
                "cancel after {} live events",
                events.len()
            );
            break;
        }
        assert_eq!(msg.watch_id, busy);
        assert!(!msg.events.is_empty());
        events.extend(msg.events);
    }
    let rev = srv.cas_create(b"/target", b"late").await.unwrap();
    events.extend(events_through_progress(&tx, &mut rx, busy, rev).await);
    assert_eq!(events, expected);
    srv.shutdown().await;
}

async fn assert_replay_cancel(cached: bool) {
    let mut cfg = test_config(random_cluster());
    cfg.watch.event_queue = 2;
    if !cached {
        cfg.watch.recent_bytes = 0;
    }
    cfg.mvcc.scan_batch = 2;
    let srv = TestServer::start_with_config(cfg).await;
    let expected = fill_backlog(&srv, if cached { 16 * 1024 } else { 128 * 1024 }).await;
    let last = expected.last().unwrap().kv.as_ref().unwrap().mod_revision;
    let (sync_tx, mut sync_rx) = srv.watch_stream().await;
    sync_tx
        .send(watch_create(b"/outside", b"", 0, false))
        .await
        .unwrap();
    let id = watch_id(&mut sync_rx).await;
    assert!(
        events_through_progress(&sync_tx, &mut sync_rx, id, last)
            .await
            .is_empty()
    );
    let (tx, mut rx) = srv.slow_watch_stream().await;
    tx.send(watch_create(b"/idle", b"", 0, false))
        .await
        .unwrap();
    let idle = watch_id(&mut rx).await;
    let start = expected[0].kv.as_ref().unwrap().mod_revision;
    tx.send(watch_create(BUSY, &prefix_end(BUSY), start, false))
        .await
        .unwrap();
    let replay = watch_id(&mut rx).await;
    let first = recv_watch(&mut rx).await;
    assert_eq!(first.watch_id, replay);
    assert!(!first.events.is_empty());
    let mut events = first.events;

    tx.send(watch_cancel(idle)).await.unwrap();
    tx.send(watch_cancel(replay)).await.unwrap();

    for id in [idle, replay] {
        loop {
            let msg = recv_watch(&mut rx).await;
            if msg.canceled {
                assert_cancel(&msg, id, 0);
                break;
            }
            assert_eq!(msg.watch_id, replay);
            assert!(!msg.events.is_empty());
            events.extend(msg.events);
        }
    }
    let factor = if cached { 5 } else { 2 };
    assert!(
        events.len() * factor < expected.len(),
        "cancel after {} replay events",
        events.len()
    );
    assert_eq!(events, expected[..events.len()]);
    let late = srv
        .cas_create(b"/registry/pods/busy/late", b"late")
        .await
        .unwrap();
    tx.send(watch_progress()).await.unwrap();
    assert_progress(&recv_watch(&mut rx).await, -1, late);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_watch_cancel_during_cached_replay() {
    assert_replay_cancel(true).await;
}

#[tokio::test]
async fn test_watch_cancel_during_storage_replay() {
    assert_replay_cancel(false).await;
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
        let id = watch_id(&mut rx).await;
        let events = events_through_progress(&tx, &mut rx, id, deleted).await;
        let original = created_kv(key, b"old", initial);
        let next = KeyValue {
            version: 2,
            create_revision: initial,
            ..created_kv(key, b"new", updated)
        };
        assert_eq!(
            events,
            [
                put_event(next.clone(), prev.then_some(original)),
                delete_event(key, deleted, prev.then_some(next))
            ]
        );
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
    let id = watch_id(&mut rx).await;
    let events = events_through_progress(&tx, &mut rx, id, last[1]).await;
    let mut previous: [Option<KeyValue>; 2] = [None, None];
    assert_eq!(events.len(), expected.len());
    for (event, (idx, revision, value)) in events.into_iter().zip(expected) {
        let mut kv = created_kv(keys[idx], &value, revision);
        if let Some(old) = &previous[idx] {
            kv.create_revision = old.create_revision;
            kv.version = old.version + 1;
        }
        assert_eq!(event, put_event(kv.clone(), previous[idx].take()));
        previous[idx] = Some(kv);
    }
    srv.shutdown().await;
}
