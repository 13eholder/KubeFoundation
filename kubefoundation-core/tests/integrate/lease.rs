// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use crate::{
    TestServer, WatchRx, created_kv, delete_event, else_get, events_through_progress, prefix_end,
    put_event, random_cluster, recv_watch, test_config, watch_create, watch_id,
};
use futures::future::join_all;
use kubefoundation_proto::etcdserverpb::LeaseGrantRequest;
use kubefoundation_proto::mvccpb::KeyValue;
use std::collections::HashSet;
use tonic::Code;

#[tokio::test]
async fn test_concurrent_lease_grants() {
    let srv = TestServer::start().await;
    let grants = join_all((0..8).map(|_| srv.grant(30))).await;
    let ids: HashSet<_> = grants.into_iter().map(Result::unwrap).collect();
    assert_eq!(ids.len(), 8);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_lease_ttl_bounds() {
    let srv = TestServer::start().await;
    for ttl in [-1, 0, 4, 5, 6, 9_000_000_000] {
        srv.grant(ttl).await.unwrap();
    }
    for ttl in [9_000_000_001, i64::MAX] {
        let err = srv.grant(ttl).await.unwrap_err();
        assert_eq!(err.code(), Code::OutOfRange);
        assert_eq!(err.message(), "etcdserver: too large lease TTL");
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn test_explicit_lease_id() {
    let srv = TestServer::start().await;
    let err = crate::bounded(
        "explicit lease id",
        srv.lease()
            .lease_grant(LeaseGrantRequest { ttl: 30, id: 123 }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);
    assert_eq!(
        err.message(),
        "etcdserver: unsupported request: explicit lease ID is not supported"
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_missing_lease_attachment() {
    let srv = TestServer::start().await;
    let key = b"/registry/events/missing";
    for lease in [999_999_999, -1] {
        let err = srv
            .cas_create_with_lease(key, b"v", lease)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        assert_eq!(err.message(), "etcdserver: requested lease not found");
        assert!(srv.get(key, 0).await.unwrap().1.is_none());
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn test_compare_before_lease_validation() {
    let srv = TestServer::start().await;
    let key = b"/registry/events/compare";
    let id = srv.grant(30).await.unwrap();
    let rev = srv.cas_create_with_lease(key, b"v", id).await.unwrap();
    let expected = KeyValue {
        lease: id,
        ..created_kv(key, b"v", rev)
    };

    for missing in [999_999_999, -1] {
        let failed = srv.cas_update(key, 0, b"nope", missing).await.unwrap();
        assert_eq!(else_get(&failed), Some(&expected));
    }
    assert_eq!(srv.get(key, 0).await.unwrap().1, Some(expected));
    srv.shutdown().await;
}

const PREFIX: &[u8] = b"/registry/events/expiry/";

async fn bind_keys(srv: &TestServer, count: u8, size: usize) -> Vec<KeyValue> {
    let id = srv.grant(5).await.unwrap();
    let writes = (0..count).map(async |i| {
        let key = format!("/registry/events/expiry/e{i:02}");
        let value = vec![i; size];
        let rev = srv
            .cas_create_with_lease(key.as_bytes(), &value, id)
            .await
            .unwrap();
        KeyValue {
            lease: id,
            ..created_kv(key.as_bytes(), &value, rev)
        }
    });
    let keys = join_all(writes).await;
    assert_eq!(
        srv.count(PREFIX, &prefix_end(PREFIX), 0).await.unwrap().1,
        i64::from(count)
    );
    keys
}

async fn expect_deletes(rx: &mut WatchRx, id: i64, expected: &[KeyValue], after: i64) -> Vec<i64> {
    let mut revisions = Vec::new();
    let mut remaining = expected;
    while !remaining.is_empty() {
        let msg = recv_watch(rx).await;
        assert_eq!(msg.watch_id, id);
        assert!(!msg.events.is_empty() && msg.events.len() <= remaining.len());
        let rev = msg.events[0].kv.as_ref().unwrap().mod_revision;
        assert!(rev > revisions.last().copied().unwrap_or(after));
        let (batch, tail) = remaining.split_at(msg.events.len());
        for (event, prior) in msg.events.into_iter().zip(batch) {
            assert_eq!(event, delete_event(&prior.key, rev, Some(prior.clone())));
        }
        revisions.push(rev);
        remaining = tail;
    }
    revisions
}

async fn assert_survives_expiry(srv: &TestServer, replacement: i64) {
    let keys = bind_keys(srv, 8, 7).await;
    let survivor = &keys[0];
    let changed = srv
        .cas_update(&survivor.key, survivor.mod_revision, b"kept", replacement)
        .await
        .unwrap();
    assert!(changed.succeeded);
    let rev = changed.header.unwrap().revision;
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(PREFIX, &prefix_end(PREFIX), rev + 1, true))
        .await
        .unwrap();
    let id = watch_id(&mut rx).await;

    let deleted = expect_deletes(&mut rx, id, &keys[1..], rev).await;

    assert_eq!(deleted.len(), 1);
    assert!(
        events_through_progress(&tx, &mut rx, id, deleted[0])
            .await
            .is_empty()
    );
    assert_eq!(
        srv.count(PREFIX, &prefix_end(PREFIX), 0).await.unwrap().1,
        1
    );
    let expected = KeyValue {
        version: 2,
        create_revision: survivor.create_revision,
        lease: replacement,
        ..created_kv(&survivor.key, b"kept", rev)
    };
    assert_eq!(srv.get(&survivor.key, 0).await.unwrap().1, Some(expected));
    assert!(srv.get(&keys[1].key, 0).await.unwrap().1.is_none());
}

#[tokio::test]
async fn test_lease_unbind_before_expiry() {
    let srv = TestServer::start().await;
    assert_survives_expiry(&srv, 0).await;
    srv.shutdown().await;
}

#[tokio::test]
async fn test_lease_rebind_before_expiry() {
    let srv = TestServer::start().await;
    let next = srv.grant(60).await.unwrap();
    assert_survives_expiry(&srv, next).await;
    srv.shutdown().await;
}

#[tokio::test]
async fn test_paged_lease_expiry() {
    let srv = TestServer::start().await;
    let keys = bind_keys(&srv, 40, 32 * 1024).await;
    let last = keys.iter().map(|kv| kv.mod_revision).max().unwrap();
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(PREFIX, &prefix_end(PREFIX), last + 1, true))
        .await
        .unwrap();
    let id = watch_id(&mut rx).await;

    let revisions = expect_deletes(&mut rx, id, &keys, last).await;

    assert!(revisions.len() > 1);
    assert!(
        events_through_progress(&tx, &mut rx, id, *revisions.last().unwrap())
            .await
            .is_empty()
    );
    assert_eq!(
        srv.count(PREFIX, &prefix_end(PREFIX), 0).await.unwrap().1,
        0
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_lease_expiry_atomic_replay() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 4;
    cfg.watch.recent_bytes = 0;
    let srv = TestServer::start_with_config(cfg).await;
    let keys = bind_keys(&srv, 40, 20 * 1024).await;
    let mut ordered = keys.clone();
    ordered.sort_by_key(|kv| kv.mod_revision);
    let last = ordered.last().unwrap().mod_revision;
    let end = prefix_end(PREFIX);
    crate::bounded("lease expiry", async {
        while srv.count(PREFIX, &end, 0).await.unwrap().1 > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;

    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(PREFIX, &end, ordered[0].mod_revision, true))
        .await
        .unwrap();
    let id = watch_id(&mut rx).await;
    let mut pending = ordered.into_iter();
    let deleted = loop {
        let msg = recv_watch(&mut rx).await;
        assert_eq!(msg.watch_id, id);
        assert!(!msg.events.is_empty());
        let mut events = msg.events.into_iter();
        while pending.len() > 0 && events.len() > 0 {
            assert_eq!(
                events.next().unwrap(),
                put_event(pending.next().unwrap(), None)
            );
        }
        if events.len() > 0 {
            break events.collect::<Vec<_>>();
        }
    };

    assert_eq!(deleted.len(), keys.len());
    let rev = deleted[0].kv.as_ref().unwrap().mod_revision;
    assert!(rev > last);
    for (event, prev) in deleted.into_iter().zip(keys) {
        assert_eq!(event, delete_event(&prev.key, rev, Some(prev.clone())));
    }
    let tail = b"/registry/events/expiry/tail";
    let live = srv.cas_create(tail, b"tail").await.unwrap();
    let events = events_through_progress(&tx, &mut rx, id, live).await;
    assert_eq!(events, [put_event(created_kv(tail, b"tail", live), None)]);
    srv.shutdown().await;
}
