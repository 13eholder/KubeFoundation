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
            client
                .lease_grant(LeaseGrantRequest { ttl: 30, id: 0 })
                .await
                .unwrap()
                .into_inner()
                .id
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
    let mut cfg = test_config(random_cluster());
    cfg.lease.revoke_page_bytes = 4096;
    let srv = TestServer::start_with_config(cfg).await;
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
    let paged_val = vec![b'p'; 256];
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
    atomic_cfg.watch.page_bytes = 256;
    atomic_cfg.lease.revoke_batch = 1000;
    atomic_cfg.lease.revoke_page_bytes = 1024 * 1024;
    let atomic_srv = TestServer::start_with_config(atomic_cfg).await;
    let atomic_lease = atomic_srv.grant(5).await.unwrap();
    let atomic_prefix = b"/registry/events/atomic/";
    let atomic_end = prefix_end(atomic_prefix);
    let atomic_val = vec![b'm'; 64];
    let mut expected_keys = HashSet::new();
    let mut first_create_rev = 0;
    for i in 0..20usize {
        let key = format!("/registry/events/atomic/e{i:02}");
        let rev = atomic_srv
            .cas_create_with_lease(key.as_bytes(), &atomic_val, atomic_lease)
            .await
            .unwrap();
        if i == 0 {
            first_create_rev = rev;
        }
        expected_keys.insert(Bytes::from(key.into_bytes()));
    }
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

    let (del_rev, seen_keys) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let msg = recv_watch(&mut arx).await;
            let deletes: Vec<_> = msg
                .events
                .iter()
                .filter(|ev| ev.r#type == EventType::Delete as i32)
                .collect();
            if deletes.is_empty() {
                continue;
            }
            assert_eq!(deletes.len(), 20);
            let rev = deletes[0].kv.as_ref().unwrap().mod_revision;
            let mut keys = HashSet::new();
            for ev in deletes {
                let kv = ev.kv.as_ref().unwrap();
                assert_eq!(kv.mod_revision, rev);
                assert_eq!(ev.prev_kv.as_ref().unwrap().value, atomic_val.as_slice());
                assert!(keys.insert(kv.key.clone()));
            }
            return (rev, keys);
        }
    })
    .await
    .unwrap();
    assert!(del_rev > first_create_rev);
    assert_eq!(seen_keys, expected_keys);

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
