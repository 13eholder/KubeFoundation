// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::LeaseGrantRequest;
use kubefoundation_proto::mvccpb::event::EventType;
use tonic::Code;

use crate::{TestServer, prefix_end, random_cluster, recv_watch, test_config, watch_create};

#[tokio::test]
async fn test_lease_grant_and_attachment() {
    let srv = TestServer::start().await;

    let mut grants = Vec::new();
    for _ in 0..8 {
        let mut client = srv.lease();
        grants.push(tokio::spawn(async move {
            let grant = client
                .lease_grant(LeaseGrantRequest { ttl: 30, id: 0 })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(grant.ttl, 30);
            grant.id
        }));
    }
    let mut ids = HashSet::new();
    for task in grants {
        assert!(ids.insert(task.await.unwrap()));
    }

    let explicit_id_err = srv
        .lease()
        .lease_grant(LeaseGrantRequest { ttl: 30, id: 123 })
        .await
        .unwrap_err();
    assert_eq!(explicit_id_err.code(), Code::Unimplemented);

    let huge_ttl_err = srv
        .lease()
        .lease_grant(LeaseGrantRequest {
            ttl: i64::MAX,
            id: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(huge_ttl_err.code(), Code::OutOfRange);

    let l1 = srv.grant(30).await.unwrap();
    let l2 = srv.grant(30).await.unwrap();
    let k1 = b"/registry/events/default/e1";
    let k2 = b"/registry/events/default/e2";

    let r1 = srv.cas_create_with_lease(k1, b"v1", l1).await.unwrap();
    let _r2 = srv.cas_create_with_lease(k2, b"v2", l1).await.unwrap();
    assert_eq!(srv.get(k1, 0).await.unwrap().1.unwrap().lease, l1);

    let rebind = srv.cas_update(k1, r1, b"v1-l2", l2).await.unwrap();
    assert!(rebind.succeeded);
    assert_eq!(srv.get(k1, 0).await.unwrap().1.unwrap().lease, l2);

    let bad_lease_err = srv
        .cas_create_with_lease(b"/registry/events/default/missing", b"v", 999_999_999)
        .await
        .unwrap_err();
    assert_eq!(bad_lease_err.code(), Code::NotFound);

    let neg_lease_err = srv
        .cas_create_with_lease(b"/registry/events/default/neg", b"v", -1)
        .await
        .unwrap_err();
    assert_eq!(neg_lease_err.code(), Code::NotFound);

    let compare_fail_first = srv.cas_update(k2, 0, b"nope", 999_999_999).await.unwrap();
    assert!(!compare_fail_first.succeeded);

    let compare_fail_neg = srv.cas_update(k2, 0, b"nope", -1).await.unwrap();
    assert!(!compare_fail_neg.succeeded);

    let unbind = srv
        .cas_update(k1, rebind.header.unwrap().revision, b"v1-free", 0)
        .await
        .unwrap();
    assert!(unbind.succeeded);
    assert_eq!(srv.get(k1, 0).await.unwrap().1.unwrap().lease, 0);

    srv.shutdown().await;
}

#[tokio::test]
async fn test_lease_expiry_and_watch_events() {
    let srv = TestServer::start().await;
    let lease_id = srv.grant(5).await.unwrap();
    let prefix = b"/registry/events/exp/";
    let end = prefix_end(prefix);

    let mut created = Vec::new();
    for i in 0..8usize {
        let key = format!("/registry/events/exp/e{i:02}");
        let rev = srv
            .cas_create_with_lease(key.as_bytes(), b"payload", lease_id)
            .await
            .unwrap();
        created.push((key, rev));
    }
    assert_eq!(srv.count(prefix, &end, 0).await.unwrap().1, 8);

    let survivor = &created[0];
    let keep = srv
        .cas_update(survivor.0.as_bytes(), survivor.1, b"unbound", 0)
        .await
        .unwrap();
    assert!(keep.succeeded);

    let (wtx, mut wrx) = srv.watch_stream().await;
    wtx.send(watch_create(prefix, &end, 0, true)).await.unwrap();
    let watch_created = recv_watch(&mut wrx).await;
    assert!(watch_created.created);

    let deleted_revs = tokio::time::timeout(Duration::from_secs(12), async {
        let mut revs = Vec::new();
        while revs.len() < 7 {
            let msg = wrx.message().await.unwrap().unwrap();
            for ev in msg.events {
                if ev.r#type == EventType::Delete as i32 {
                    assert_eq!(ev.prev_kv.unwrap().value, b"payload".as_slice());
                    revs.push(ev.kv.unwrap().mod_revision);
                }
            }
        }
        revs
    })
    .await
    .unwrap();
    assert_eq!(deleted_revs.len(), 7);
    assert!(deleted_revs.iter().all(|&r| r == deleted_revs[0]));

    assert_eq!(srv.count(prefix, &end, 0).await.unwrap().1, 1);
    assert_eq!(
        srv.get(survivor.0.as_bytes(), 0)
            .await
            .unwrap()
            .1
            .unwrap()
            .value,
        Bytes::from_static(b"unbound")
    );
    assert!(
        srv.get(created[1].0.as_bytes(), 0)
            .await
            .unwrap()
            .1
            .is_none()
    );

    let paged_lease = srv.grant(5).await.unwrap();
    let paged_prefix = b"/registry/events/paged/";
    let paged_end = prefix_end(paged_prefix);
    let paged_val = vec![b'p'; 32 * 1024];
    for i in 0..40usize {
        let key = format!("/registry/events/paged/e{i:02}");
        srv.cas_create_with_lease(key.as_bytes(), &paged_val, paged_lease)
            .await
            .unwrap();
    }
    wtx.send(watch_create(paged_prefix, &paged_end, 0, true))
        .await
        .unwrap();
    let paged_watch = recv_watch(&mut wrx).await;
    assert!(paged_watch.created);

    let paged_revs = tokio::time::timeout(Duration::from_secs(12), async {
        let mut revs = Vec::new();
        while revs.len() < 40 {
            let msg = wrx.message().await.unwrap().unwrap();
            if msg.watch_id != paged_watch.watch_id {
                continue;
            }
            for ev in msg.events {
                if ev.r#type == EventType::Delete as i32 {
                    assert_eq!(ev.prev_kv.unwrap().value, paged_val.as_slice());
                    revs.push(ev.kv.unwrap().mod_revision);
                }
            }
        }
        revs
    })
    .await
    .unwrap();
    assert_eq!(paged_revs.len(), 40);
    assert!(paged_revs.first().unwrap() < paged_revs.last().unwrap());
    assert_eq!(srv.count(paged_prefix, &paged_end, 0).await.unwrap().1, 0);

    srv.shutdown().await;

    let mut atomic_cfg = test_config(random_cluster());
    atomic_cfg.mvcc.scan_batch = 4;
    atomic_cfg.watch.recent_bytes = 0;
    let atomic_srv = TestServer::start_with_config(atomic_cfg).await;
    let atomic_lease = atomic_srv.grant(5).await.unwrap();
    let atomic_prefix = b"/registry/events/atomic/";
    let atomic_end = prefix_end(atomic_prefix);
    let mut expected = Vec::new();
    for i in 0..40u8 {
        let key = format!("/registry/events/atomic/e{i:02}");
        let value = vec![i; 20 * 1024];
        let rev = atomic_srv
            .cas_create_with_lease(key.as_bytes(), &value, atomic_lease)
            .await
            .unwrap();
        expected.push((key, value, rev));
    }
    let first_create_rev = expected[0].2;
    tokio::time::timeout(Duration::from_secs(12), async {
        while atomic_srv
            .count(atomic_prefix, &atomic_end, 0)
            .await
            .unwrap()
            .1
            > 0
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let (atx, mut arx) = atomic_srv.watch_stream().await;
    atx.send(watch_create(
        atomic_prefix,
        &atomic_end,
        first_create_rev,
        true,
    ))
    .await
    .unwrap();
    assert!(recv_watch(&mut arx).await.created);

    let del_rev = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let msg = recv_watch(&mut arx).await;
            let Some(start) = msg
                .events
                .iter()
                .position(|ev| ev.r#type == EventType::Delete as i32)
            else {
                continue;
            };
            let deletes = &msg.events[start..];
            assert_eq!(deletes.len(), expected.len());
            let rev = deletes[0].kv.as_ref().unwrap().mod_revision;
            for (ev, (key, value, created)) in deletes.iter().zip(&expected) {
                assert_eq!(ev.r#type, EventType::Delete as i32);
                let kv = ev.kv.as_ref().unwrap();
                let prev = ev.prev_kv.as_ref().unwrap();
                assert_eq!(kv.key, key.as_bytes());
                assert_eq!(kv.mod_revision, rev);
                assert_eq!(prev.key, kv.key);
                assert_eq!(prev.mod_revision, *created);
                assert_eq!(prev.value, value.as_slice());
            }
            return rev;
        }
    })
    .await
    .unwrap();
    assert!(del_rev > expected.last().unwrap().2);

    let after_rev = atomic_srv
        .cas_create(b"/registry/events/atomic/after", b"tail")
        .await
        .unwrap();
    let tail_msg = recv_watch(&mut arx).await;
    assert_eq!(tail_msg.events.len(), 1);
    assert_eq!(
        tail_msg.events[0].kv.as_ref().unwrap().mod_revision,
        after_rev
    );

    atomic_srv.shutdown().await;
}
