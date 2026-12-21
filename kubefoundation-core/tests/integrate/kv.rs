// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use kubefoundation_proto::Message;
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::response_op::Response as OpResponse;
use kubefoundation_proto::etcdserverpb::{
    Compare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest,
};
use tonic::Code;

use crate::{
    TestServer, bounded, created_kv, else_get, events_through_progress, prefix_end, put_event,
    put_txn, random_cluster, test_config, watch_create, watch_id,
};
use futures::future::join_all;
use kubefoundation_proto::etcdserverpb::RangeResponse;
use kubefoundation_proto::mvccpb::KeyValue;

#[tokio::test]
async fn test_unconditional_txn() {
    let srv = TestServer::start().await;
    let key = Bytes::from_static(b"k");
    let txn = |op| TxnRequest {
        success: vec![RequestOp { request: Some(op) }],
        ..Default::default()
    };
    for (version, value) in [(1, b"v1"), (2, b"v2")] {
        let put = OpRequest::RequestPut(PutRequest {
            key: key.clone(),
            value: Bytes::from_static(value),
            ..Default::default()
        });
        let resp = srv.txn(txn(put)).await.unwrap();
        assert!(resp.succeeded);
        let kv = srv.get(&key, 0).await.unwrap().1.unwrap();
        assert_eq!(kv.value, value.as_slice());
        assert_eq!(kv.version, version);
        assert_eq!(kv.mod_revision, resp.header.unwrap().revision);
    }
    for deleted in [1, 0] {
        let delete = OpRequest::RequestDeleteRange(DeleteRangeRequest {
            key: key.clone(),
            ..Default::default()
        });
        let resp = srv.txn(txn(delete)).await.unwrap();
        assert!(resp.succeeded);
        assert!(matches!(
            &resp.responses[0].response,
            Some(OpResponse::ResponseDeleteRange(del)) if del.deleted == deleted
        ));
    }
    assert!(srv.get(&key, 0).await.unwrap().1.is_none());
    srv.shutdown().await;
}

#[tokio::test]
async fn test_mod_compare() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/default/p1";

    let r1 = srv.cas_create(key, b"v1").await.unwrap();
    let (h1, kv1) = srv.get(key, 0).await.unwrap();
    let kv1 = kv1.unwrap();
    assert!(h1 >= r1);
    assert_eq!(kv1.key, key.as_slice());
    assert_eq!(kv1.value, b"v1".as_slice());
    assert_eq!(kv1.create_revision, r1);
    assert_eq!(kv1.mod_revision, r1);
    assert_eq!(kv1.version, 1);

    let stale = srv.cas_update(key, 0, b"bad", 0).await.unwrap();
    assert!(!stale.succeeded);
    assert_eq!(else_get(&stale), Some(&kv1));
    let upd = srv.cas_update(key, r1, b"v2", 0).await.unwrap();
    assert!(upd.succeeded);
    let r2 = upd.header.unwrap().revision;
    assert!(r2 > r1);
    let (_, kv2) = srv.get(key, 0).await.unwrap();
    let kv2 = kv2.unwrap();
    assert_eq!(kv2.value, b"v2".as_slice());
    assert_eq!(kv2.create_revision, r1);
    assert_eq!(kv2.mod_revision, r2);
    assert_eq!(kv2.version, 2);

    srv.shutdown().await;
}

#[tokio::test]
async fn test_version_compare() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/version";
    let first = srv.cas_create(key, b"v1").await.unwrap();
    let mut request = put_txn(key, 0, b"", 0);
    request.compare[0].target = CompareTarget::Version as i32;
    request.compare[0].target_union = Some(TargetUnion::Version(1));

    let update = srv.txn(request.clone()).await.unwrap();
    assert!(update.succeeded);
    let expected = KeyValue {
        create_revision: first,
        version: 2,
        ..created_kv(key, b"", update.header.unwrap().revision)
    };

    let stale = srv.txn(request.clone()).await.unwrap();
    assert_eq!(else_get(&stale), Some(&expected));
    request.failure.clear();
    let stale = srv.txn(request).await.unwrap();
    assert!(!stale.succeeded && stale.responses.is_empty());
    assert_eq!(srv.get(key, 0).await.unwrap().1, Some(expected));
    srv.shutdown().await;
}

#[tokio::test]
async fn test_delete_and_recreate() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/reborn";
    let initial = srv.cas_create(key, b"v1").await.unwrap();

    let deleted = srv.cas_delete(key, initial).await.unwrap();

    assert!(deleted.succeeded);
    assert!(
        matches!(&deleted.responses[0].response, Some(OpResponse::ResponseDeleteRange(del)) if del.deleted == 1)
    );
    assert!(srv.get(key, 0).await.unwrap().1.is_none());
    assert!(else_get(&srv.cas_delete(key, initial).await.unwrap()).is_none());
    let reborn = srv.cas_create(key, b"reborn").await.unwrap();
    assert!(reborn > deleted.header.unwrap().revision);
    assert_eq!(
        srv.get(key, 0).await.unwrap().1.unwrap(),
        created_kv(key, b"reborn", reborn)
    );
    srv.shutdown().await;
}

async fn assert_cas_race(srv: &TestServer, previous: Option<KeyValue>) {
    let key = b"/registry/pods/default/race";
    let expected_mod = previous.as_ref().map_or(0, |kv| kv.mod_revision);
    let (tx, mut rx) = srv.watch_stream().await;
    tx.send(watch_create(key, b"", 0, true)).await.unwrap();
    let id = watch_id(&mut rx).await;
    let values: Vec<_> = (0..8).map(|i| format!("winner-{i}")).collect();

    let outcomes = join_all(
        values
            .iter()
            .map(|value| srv.cas_update(key, expected_mod, value.as_bytes(), 0)),
    )
    .await;
    let responses: Vec<_> = outcomes.into_iter().map(Result::unwrap).collect();

    let mut winners = responses
        .iter()
        .enumerate()
        .filter(|(_, resp)| resp.succeeded);
    let (i, winner) = winners.next().expect("no CAS winner");
    assert!(winners.next().is_none());
    let revision = winner.header.unwrap().revision;
    assert!(revision > expected_mod);
    let mut expected = created_kv(key, values[i].as_bytes(), revision);
    if let Some(old) = &previous {
        expected.version = old.version + 1;
        expected.create_revision = old.create_revision;
    }
    for loser in responses.iter().filter(|resp| !resp.succeeded) {
        assert_eq!(else_get(loser), Some(&expected));
    }
    assert_eq!(srv.get(key, 0).await.unwrap().1.as_ref(), Some(&expected));
    let events = events_through_progress(&tx, &mut rx, id, revision).await;
    assert_eq!(events, [put_event(expected, previous)]);
}

#[tokio::test]
async fn test_concurrent_create() {
    let srv = TestServer::start().await;
    assert_cas_race(&srv, None).await;
    srv.shutdown().await;
}

#[tokio::test]
async fn test_concurrent_update() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/default/race";
    let first = srv.cas_create(key, b"initial").await.unwrap();
    assert_cas_race(&srv, Some(created_kv(key, b"initial", first))).await;
    srv.shutdown().await;
}

#[tokio::test]
async fn test_commit_hint_chunk_boundaries() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.commit_cache_entries = 1;
    cfg.mvcc.value_cache_bytes = 1;
    let srv = TestServer::start_with_config(cfg).await;
    let key = b"/registry/configmaps/default/prefetch";

    for len in [0, 1, 65_024, 65_025, 130_048, 131_072, 131_073] {
        let value: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let created = srv.cas_create(key, &value).await.unwrap();
        let kv = srv.get(key, 0).await.unwrap().1.unwrap();
        assert_eq!(kv.value, value);
        assert_eq!(kv.version, 1);
        assert_eq!(kv.create_revision, created);
        assert_eq!(kv.mod_revision, created);

        let replacement = vec![0xff; len];
        let updated = srv.cas_update(key, created, &replacement, 0).await.unwrap();
        assert!(updated.succeeded);
        let revision = updated.header.unwrap().revision;
        let stale = srv.cas_update(key, created, b"stale", 0).await.unwrap();
        assert!(!stale.succeeded);
        let Some(OpResponse::ResponseRange(range)) = stale.responses[0].response.as_ref() else {
            panic!("expected else-get range response");
        };
        assert_eq!(range.kvs.len(), 1);
        let current = &range.kvs[0];
        assert_eq!(current.value, replacement);
        assert_eq!(current.version, 2);
        assert_eq!(current.create_revision, created);
        assert_eq!(current.mod_revision, revision);
        assert!(srv.cas_delete(key, revision).await.unwrap().succeeded);
        assert!(srv.get(key, 0).await.unwrap().1.is_none());
        assert_eq!(srv.get(key, created).await.unwrap().1.unwrap(), kv);
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn test_large_value_chunking() {
    let srv = TestServer::start().await;
    let key = b"/registry/configmaps/default/big";

    let big_a: Vec<u8> = (0..300 * 1024 + 137).map(|i| (i % 251) as u8).collect();
    let r1 = srv.cas_create(key, &big_a).await.unwrap();
    assert_eq!(srv.get(key, 0).await.unwrap().1.unwrap().value, big_a);

    let small = b"tiny".as_slice();
    let r2 = srv
        .cas_update(key, r1, small, 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;
    assert_eq!(srv.get(key, 0).await.unwrap().1.unwrap().value, small);

    let big_b = vec![0x62u8; 40 * 1024];
    let r3 = srv
        .cas_update(key, r2, &big_b, 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;
    assert_eq!(srv.get(key, 0).await.unwrap().1.unwrap().value, big_b);
    assert_eq!(srv.get(key, r1).await.unwrap().1.unwrap().value, big_a);
    let end = prefix_end(key);
    let keys = srv
        .range(RangeRequest {
            key: Bytes::from_static(key),
            range_end: Bytes::copy_from_slice(&end),
            revision: r1,
            keys_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(keys.kvs.len(), 1);
    assert!(keys.kvs[0].value.is_empty());
    assert_eq!(keys.kvs[0].mod_revision, r1);
    assert_eq!(srv.count(key, &end, r1).await.unwrap().1, 1);
    assert_eq!(srv.get(key, r2).await.unwrap().1.unwrap().value, small);
    assert_eq!(srv.get(key, r3).await.unwrap().1.unwrap().value, big_b);

    srv.shutdown().await;
}

#[tokio::test]
async fn test_historical_point_read() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/default/hist";
    let key_adj = b"/registry/pods/default/hist\x00";

    let r1 = srv.cas_create(key, b"v1").await.unwrap();
    let r2 = srv
        .cas_update(key, r1, b"v2", 0)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;
    let r3 = srv
        .cas_delete(key, r2)
        .await
        .unwrap()
        .header
        .unwrap()
        .revision;
    let r4 = srv.cas_create(key, b"v4").await.unwrap();
    let r5 = srv.cas_create(key_adj, b"adj").await.unwrap();

    assert_eq!(
        srv.get(key, r1).await.unwrap().1.unwrap().value,
        b"v1".as_slice()
    );
    assert_eq!(
        srv.get(key, r2).await.unwrap().1.unwrap().value,
        b"v2".as_slice()
    );
    assert!(srv.get(key, r3).await.unwrap().1.is_none());
    assert_eq!(
        srv.get(key, r4).await.unwrap().1.unwrap().value,
        b"v4".as_slice()
    );
    assert!(srv.get(key_adj, r4).await.unwrap().1.is_none());
    assert_eq!(
        srv.get(key_adj, r5).await.unwrap().1.unwrap().value,
        b"adj".as_slice()
    );

    let end = prefix_end(key);
    let (header, count) = srv.count(key, &end, r1).await.unwrap();
    assert!(header >= r5);
    assert_eq!(count, 1);
    srv.shutdown().await;
}

const COMPACTED: &str = "etcdserver: mvcc: required revision has been compacted";
fn assert_revision_error(error: tonic::Status, message: &str) {
    assert_eq!(error.code(), Code::OutOfRange);
    assert_eq!(error.message(), message);
}

async fn assert_invalid_revision(srv: &TestServer, revision: i64, message: &str) {
    let key = b"/registry/pods/history";
    let end = prefix_end(key);
    assert_revision_error(srv.get(key, revision).await.unwrap_err(), message);
    for (limit, count_only) in [(0, true), (0, false), (1, false)] {
        let err = srv
            .range(RangeRequest {
                key: Bytes::from_static(key),
                range_end: Bytes::copy_from_slice(&end),
                revision,
                limit,
                count_only,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_revision_error(err, message);
    }
    assert_revision_error(srv.compact(revision, false).await.unwrap_err(), message);
}

#[tokio::test]
async fn test_future_revision() {
    let srv = TestServer::start().await;
    assert_invalid_revision(
        &srv,
        i64::MAX / 2,
        "etcdserver: mvcc: required revision is a future revision",
    )
    .await;
    srv.shutdown().await;
}

#[tokio::test]
async fn test_compact_boundary() {
    let srv = TestServer::start().await;
    let key = b"/registry/pods/history";
    let first = srv.cas_create(key, b"old").await.unwrap();
    let next = srv.cas_update(key, first, b"new", 0).await.unwrap();
    assert!(next.succeeded);
    let boundary = next.header.unwrap().revision;

    srv.compact(boundary, true).await.unwrap();

    assert_invalid_revision(&srv, first, COMPACTED).await;
    assert_eq!(
        srv.get(key, boundary).await.unwrap().1.unwrap().value,
        b"new".as_slice()
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_range_snapshot_before_delete() {
    let srv = TestServer::start().await;
    let prefix = b"/registry/pods/before-delete/";
    let end = prefix_end(prefix);
    let key = b"/registry/pods/before-delete/a";
    let rev = srv.cas_create(key, b"old").await.unwrap();
    let snapshot = srv
        .cas_create(b"/registry/pods/before-delete/b", b"")
        .await
        .unwrap();
    assert!(srv.cas_delete(key, rev).await.unwrap().succeeded);
    assert!(srv.get(key, 0).await.unwrap().1.is_none());
    let old = srv.get(key, snapshot).await.unwrap().1.unwrap();
    assert_eq!(old.value, b"old".as_slice());
    assert_eq!(srv.count(prefix, &end, snapshot).await.unwrap().1, 2);
    for keys_only in [true, false] {
        let result = srv
            .range(RangeRequest {
                key: Bytes::from_static(prefix),
                range_end: Bytes::copy_from_slice(&end),
                revision: snapshot,
                keys_only,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(result.count, 2);
        assert_eq!(result.kvs[0].mod_revision, rev);
        assert_eq!(
            result.kvs[0].value.as_ref(),
            if keys_only { &b""[..] } else { &b"old"[..] }
        );
        assert_eq!(result.kvs[1].mod_revision, snapshot);
        assert!(result.kvs[1].value.is_empty());
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn test_range_page_buffered_tail() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 4;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/other/page/";
    let keys: [&[u8]; 6] = [b"a", b"b", b"c", b"c\0", b"d", b"e"];
    let mut created = Vec::new();
    for suffix in keys {
        let key = [prefix.as_slice(), suffix].concat();
        let rev = srv.cas_create(&key, b"v").await.unwrap();
        created.push((key, rev));
    }
    let delete = srv.cas_delete(&created[1].0, created[1].1).await.unwrap();
    let revision = delete.header.unwrap().revision;
    assert!(
        srv.cas_delete(&created[2].0, created[2].1)
            .await
            .unwrap()
            .succeeded
    );
    for (rev, count) in [(0, 4), (revision, 5)] {
        let page = srv
            .range(RangeRequest {
                key: Bytes::from_static(prefix),
                range_end: Bytes::from(prefix_end(prefix)),
                revision: rev,
                limit: 1,
                keys_only: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.count, count);
        assert!(page.more);
        assert_eq!(page.kvs.len(), 1);
        assert_eq!(page.kvs[0].key, created[0].0);
    }
    srv.shutdown().await;
}

fn continuation(kv: &KeyValue) -> Bytes {
    let mut key = kv.key.to_vec();
    key.push(0);
    Bytes::from(key)
}

async fn collect_pages(
    srv: &TestServer,
    mut req: RangeRequest,
    mut page: RangeResponse,
    max_rows: usize,
) -> Vec<KeyValue> {
    let mut all = Vec::new();
    let total = usize::try_from(page.count).unwrap();
    assert!(total <= max_rows);
    let limit = usize::try_from(req.limit).unwrap();
    assert!(limit > 0);
    if req.revision == 0 {
        req.revision = page.header.unwrap().revision;
    }
    loop {
        let remaining = total - all.len();
        assert!(page.header.unwrap().revision >= req.revision);
        assert_eq!(page.count, remaining as i64);
        assert_eq!(page.kvs.len(), remaining.min(limit));
        assert_eq!(page.more, remaining > limit);
        for kv in page.kvs {
            assert!(kv.key >= req.key && kv.key < req.range_end);
            assert!(kv.mod_revision <= req.revision);
            req.key = continuation(&kv);
            all.push(kv);
        }
        if !page.more {
            return all;
        }
        page = srv.range(req.clone()).await.unwrap();
    }
}

#[tokio::test]
async fn test_page_snapshot_compact() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 4;
    let srv = TestServer::start_with_config(cfg).await;

    let prefix = b"/registry/pods/page/";
    let end = prefix_end(prefix);
    let mut revs = Vec::new();
    for i in 0..25usize {
        let key = format!("/registry/pods/page/k{i:02}");
        let val = format!("v{i:02}");
        let r = srv
            .cas_create(key.as_bytes(), val.as_bytes())
            .await
            .unwrap();
        revs.push((key, r));
    }
    for i in (1..25usize).step_by(3) {
        let (key, rev) = &revs[i];
        let del = srv.cas_delete(key.as_bytes(), *rev).await.unwrap();
        assert!(del.succeeded);
    }

    let request = RangeRequest {
        key: Bytes::from_static(prefix),
        range_end: Bytes::from(end.clone()),
        limit: 6,
        ..Default::default()
    };
    let first_page = srv.range(request.clone()).await.unwrap();
    let snap_rev = first_page.header.unwrap().revision;
    assert_eq!(first_page.kvs.len(), 6);
    assert!(first_page.more);

    let r_after = srv
        .cas_create(b"/registry/pods/page/k99", b"late")
        .await
        .unwrap();
    assert!(r_after > snap_rev);

    let next = RangeRequest {
        key: continuation(first_page.kvs.last().unwrap()),
        revision: snap_rev,
        ..request.clone()
    };
    srv.compact(snap_rev, false).await.unwrap();
    let collected = collect_pages(&srv, request, first_page, revs.len()).await;
    let expected: Vec<_> = revs
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 3 != 1)
        .map(|(i, (key, rev))| created_kv(key.as_bytes(), format!("v{i:02}").as_bytes(), *rev))
        .collect();
    assert_eq!(collected, expected);
    let keys_only = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            keys_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(keys_only.kvs.len(), expected.len() + 1);
    assert!(keys_only.kvs.iter().all(|kv| kv.value.is_empty()));
    assert_eq!(keys_only.kvs.last().unwrap().mod_revision, r_after);
    srv.compact(r_after, false).await.unwrap();
    assert_revision_error(srv.range(next).await.unwrap_err(), COMPACTED);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_page_leading_tombstones() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 4;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/page/";
    let end = prefix_end(prefix);
    let mut revs = Vec::new();
    for i in 0..10 {
        let key = format!("/registry/pods/page/k{i:02}");
        let rev = srv.cas_create(key.as_bytes(), b"value").await.unwrap();
        revs.push((key, rev));
    }
    for (key, rev) in &revs[..8] {
        assert!(
            srv.cas_delete(key.as_bytes(), *rev)
                .await
                .unwrap()
                .succeeded
        );
    }

    let small = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(small.count, 2);
    assert!(small.more);
    assert_eq!(small.kvs.len(), 1);
    assert_eq!(small.kvs[0].key, revs[8].0.as_bytes());

    srv.shutdown().await;
}

#[tokio::test]
async fn test_range_count_fast_path() {
    let srv = TestServer::start().await;

    let keys: [&[u8]; 7] = [
        b"/registry/pods/default/p1",
        b"/registry/pods/default/p2",
        b"/registry/pods/kube-system/p3",
        b"/registry/services/specs/default/s1",
        b"/registry/services/endpoints/kube-system/e1",
        b"/registry/1/2/3/4/5/deep1",
        b"/other/pods/default/o1",
    ];
    let mut created = Vec::new();
    for key in keys {
        let rev = srv.cas_create(key, b"v").await.unwrap();
        created.push((key, rev));
    }
    let rev_all = created.last().unwrap().1;

    assert_eq!(
        srv.count(b"/registry/", &prefix_end(b"/registry/"), 0)
            .await
            .unwrap()
            .1,
        6
    );
    assert_eq!(
        srv.count(b"/registry/pods/", &prefix_end(b"/registry/pods/"), 0)
            .await
            .unwrap()
            .1,
        3
    );
    assert_eq!(
        srv.count(
            b"/registry/pods/default/",
            &prefix_end(b"/registry/pods/default/"),
            0,
        )
        .await
        .unwrap()
        .1,
        2
    );
    assert_eq!(
        srv.count(
            b"/registry/services/specs/default/",
            &prefix_end(b"/registry/services/specs/default/"),
            0,
        )
        .await
        .unwrap()
        .1,
        1
    );
    for prefix in [
        b"/registry/1/2/3/".as_slice(),
        b"/registry/1/2/3/4/",
        b"/registry/1/2/3/4/5/",
    ] {
        assert_eq!(
            srv.count(prefix, &prefix_end(prefix), 0).await.unwrap().1,
            1
        );
    }
    assert_eq!(
        srv.count(b"/other/pods/", &prefix_end(b"/other/pods/"), 0)
            .await
            .unwrap()
            .1,
        1
    );

    srv.cas_delete(created[0].0, created[0].1).await.unwrap();
    assert_eq!(
        srv.count(
            b"/registry/pods/default/",
            &prefix_end(b"/registry/pods/default/"),
            0,
        )
        .await
        .unwrap()
        .1,
        1
    );
    assert_eq!(
        srv.count(
            b"/registry/pods/default/",
            &prefix_end(b"/registry/pods/default/"),
            rev_all,
        )
        .await
        .unwrap()
        .1,
        2
    );

    srv.shutdown().await;
}

async fn assert_projections(srv: &TestServer, req: &RangeRequest, expected: &[KeyValue]) {
    let full = srv.range(req.clone()).await.unwrap();
    assert!(!full.more);
    assert_eq!(full.count, expected.len() as i64);
    assert_eq!(full.kvs, expected);
    let keys = srv
        .range(RangeRequest {
            keys_only: true,
            ..req.clone()
        })
        .await
        .unwrap();
    assert!(!keys.more);
    assert_eq!(keys.count, full.count);
    let projected: Vec<_> = expected
        .iter()
        .cloned()
        .map(|mut kv| {
            kv.value = Bytes::new();
            kv
        })
        .collect();
    assert_eq!(keys.kvs, projected);
    assert_eq!(
        srv.count(&req.key, &req.range_end, req.revision)
            .await
            .unwrap()
            .1,
        full.count
    );
}

async fn assert_split_pages(srv: &TestServer, req: &RangeRequest, expected: &[KeyValue]) {
    for limit in [expected.len() as i64, 130] {
        let request = RangeRequest {
            limit,
            ..req.clone()
        };
        let first = srv.range(request.clone()).await.unwrap();
        assert_eq!(
            collect_pages(srv, request, first, expected.len()).await,
            expected
        );
    }
}

#[tokio::test]
async fn test_historical_split_scan() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 32;
    cfg.mvcc.scan_concurrency = 16;
    let srv = TestServer::start_with_config(cfg).await;

    let prefix = b"/registry/pods/split/";
    let end = prefix_end(prefix);
    let pad = "x".repeat(900);
    let total_initial = 1200usize;
    let tail_start = 1120usize;

    let make_key = |i: usize| format!("/registry/pods/split/{pad}/k{i:04}");
    let make_val = |i: usize, tag: u8| -> Vec<u8> {
        if i.is_multiple_of(20) {
            let mut v = vec![tag; 20 * 1024 + (i % 97)];
            v[0..4].copy_from_slice(&(i as u32).to_be_bytes());
            v
        } else {
            format!("val-{tag}-{i:04}").into_bytes()
        }
    };

    let mut mod_revs = vec![0i64; total_initial];
    for chunk_start in (0..total_initial).step_by(32) {
        let chunk_end = (chunk_start + 32).min(total_initial);
        let writes = (chunk_start..chunk_end).map(async |i| {
            srv.cas_create(make_key(i).as_bytes(), &make_val(i, b'a'))
                .await
                .unwrap()
        });
        mod_revs[chunk_start..chunk_end].copy_from_slice(&join_all(writes).await);
    }
    let created = mod_revs.clone();
    let to_delete: Vec<usize> = (0..total_initial)
        .filter(|&i| i >= tail_start || i % 2 == 1)
        .collect();
    for chunk in to_delete.chunks(32) {
        let deletes = join_all(chunk.iter().map(async |&i| {
            srv.cas_delete(make_key(i).as_bytes(), mod_revs[i])
                .await
                .unwrap()
        }))
        .await;
        for (&i, delete) in chunk.iter().zip(deletes) {
            assert!(delete.succeeded);
            mod_revs[i] = delete.header.unwrap().revision;
        }
    }
    let mut snap_expected = Vec::new();
    let mut snap_rev = *mod_revs.iter().max().unwrap();
    for (i, mod_rev) in mod_revs.iter_mut().enumerate().take(tail_start) {
        if !i.is_multiple_of(2) {
            continue;
        }
        let key = make_key(i);
        let val = if i.is_multiple_of(10) {
            let updated = make_val(i, b'b');
            let resp = srv
                .cas_update(key.as_bytes(), *mod_rev, &updated, 0)
                .await
                .unwrap();
            assert!(resp.succeeded);
            *mod_rev = resp.header.unwrap().revision;
            snap_rev = snap_rev.max(*mod_rev);
            updated
        } else {
            make_val(i, b'a')
        };
        let mut kv = created_kv(key.as_bytes(), &val, created[i]);
        if *mod_rev != created[i] {
            kv.mod_revision = *mod_rev;
            kv.version = 2;
        }
        snap_expected.push(kv);
    }

    let mut post_deleted = 0usize;
    for (i, &mod_rev) in mod_revs.iter().enumerate().take(tail_start) {
        if i.is_multiple_of(8) {
            let del = srv
                .cas_delete(make_key(i).as_bytes(), mod_rev)
                .await
                .unwrap();
            assert!(del.succeeded);
            post_deleted += 1;
        } else if i.is_multiple_of(2) && i.is_multiple_of(6) {
            let late_val = make_val(i, b'c');
            let upd = srv
                .cas_update(make_key(i).as_bytes(), mod_rev, &late_val, 0)
                .await
                .unwrap();
            assert!(upd.succeeded);
        } else if !i.is_multiple_of(2) && i % 15 == 1 {
            srv.cas_create(make_key(i).as_bytes(), b"recreated")
                .await
                .unwrap();
        }
    }
    let mut post_created = 0usize;
    for i in total_initial..(total_initial + 40) {
        srv.cas_create(make_key(i).as_bytes(), &make_val(i, b'd'))
            .await
            .unwrap();
        post_created += 1;
    }
    let recreated = (0..tail_start)
        .filter(|&i| !i.is_multiple_of(2) && i % 15 == 1)
        .count();
    let expected_latest_count = snap_expected.len() - post_deleted + recreated + post_created;

    let request = RangeRequest {
        key: Bytes::from_static(prefix),
        range_end: Bytes::from(end.clone()),
        revision: snap_rev,
        ..Default::default()
    };
    assert_projections(&srv, &request, &snap_expected).await;
    assert_split_pages(&srv, &request, &snap_expected).await;
    let (_, latest_count) = srv.count(prefix, &end, 0).await.unwrap();
    assert_eq!(latest_count, expected_latest_count as i64);

    let latest_page = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end),
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(latest_page.more);
    assert_eq!(latest_page.count, expected_latest_count as i64);
    assert_eq!(latest_page.kvs.len(), 100);

    srv.shutdown().await;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WinState {
    value: Vec<u8>,
    create: i64,
    modr: i64,
    version: i64,
}

type WinLog = Vec<(i64, Vec<u8>, Option<Vec<u8>>)>;

fn win_value(i: usize, step: usize) -> Vec<u8> {
    if (i + step).is_multiple_of(5) {
        let mut v = vec![(step % 251) as u8; 20 * 1024 + i];
        v[0..8].copy_from_slice(&(step as u64).to_be_bytes());
        v
    } else {
        format!("v-{i:02}-{step}").into_bytes()
    }
}

fn win_apply(
    base: &std::collections::BTreeMap<Vec<u8>, WinState>,
    log: &WinLog,
    rev: i64,
) -> Vec<(Vec<u8>, WinState)> {
    let mut state = base.clone();
    for (op_rev, key, value) in log.iter().filter(|(r, _, _)| *r <= rev) {
        match value {
            Some(value) => {
                let next = match state.get(key) {
                    Some(prev) => WinState {
                        value: value.clone(),
                        create: prev.create,
                        modr: *op_rev,
                        version: prev.version + 1,
                    },
                    None => WinState {
                        value: value.clone(),
                        create: *op_rev,
                        modr: *op_rev,
                        version: 1,
                    },
                };
                state.insert(key.clone(), next);
            }
            None => {
                state.remove(key);
            }
        }
    }
    state.into_iter().collect()
}

fn win_assert(kvs: &[kubefoundation_proto::mvccpb::KeyValue], expected: &[(Vec<u8>, WinState)]) {
    assert_eq!(kvs.len(), expected.len());
    for (kv, (key, st)) in kvs.iter().zip(expected) {
        assert_eq!(kv.key.as_ref(), key.as_slice());
        assert_eq!(kv.value.as_ref(), st.value.as_slice());
        assert_eq!(kv.create_revision, st.create);
        assert_eq!(kv.mod_revision, st.modr);
        assert_eq!(kv.version, st.version);
        assert_eq!(kv.lease, 0);
    }
}

async fn assert_window_history(
    srv: &TestServer,
    request: RangeRequest,
    expected: &[(Vec<u8>, WinState)],
) {
    let kvs: Vec<_> = expected
        .iter()
        .map(|(key, state)| KeyValue {
            create_revision: state.create,
            mod_revision: state.modr,
            version: state.version,
            ..created_kv(key, &state.value, state.create)
        })
        .collect();
    assert_projections(srv, &request, &kvs).await;
    for kv in kvs.iter().step_by(23) {
        assert_eq!(
            srv.get(&kv.key, request.revision).await.unwrap().1.as_ref(),
            Some(kv)
        );
    }
}

#[tokio::test]
async fn test_range_window_snapshot() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 16;
    cfg.mvcc.scan_concurrency = 4;
    cfg.mvcc.value_cache_bytes = 64 * 1024;
    cfg.mvcc.commit_cache_entries = 64;
    let srv = TestServer::start_with_config(cfg).await;
    let prefix = b"/registry/pods/win/";
    let end = prefix_end(prefix);
    let total = 700usize;
    let pad = "w".repeat(900);
    let key_of = |i: usize| format!("/registry/pods/win/{pad}/k{i:04}").into_bytes();

    let mut base = std::collections::BTreeMap::new();
    for chunk_start in (0..total).step_by(32) {
        let chunk_end = (chunk_start + 32).min(total);
        let writes = (chunk_start..chunk_end).map(async |i| {
            let key = key_of(i);
            let value = win_value(i, 0);
            let rev = srv.cas_create(&key, &value).await.unwrap();
            (key, value, rev)
        });
        for (key, value, rev) in join_all(writes).await {
            base.insert(
                key,
                WinState {
                    value,
                    create: rev,
                    modr: rev,
                    version: 1,
                },
            );
        }
    }

    let stop = std::sync::atomic::AtomicBool::new(false);
    let (published, mut latest) = tokio::sync::watch::channel(0i64);
    let writer = async {
        let keys: Vec<Vec<u8>> = (0..total).map(&key_of).collect();
        let mut live: std::collections::BTreeMap<Vec<u8>, i64> =
            base.iter().map(|(k, st)| (k.clone(), st.modr)).collect();
        let mut log: WinLog = Vec::new();
        let mut step = 1usize;
        while !stop.load(std::sync::atomic::Ordering::Acquire) && step <= 1500 {
            let i = (step * 37) % total;
            let key = keys[i].clone();
            let rev = match live.get(&key).copied() {
                Some(modr) if step.is_multiple_of(3) => {
                    let resp = srv.cas_delete(&key, modr).await.unwrap();
                    assert!(resp.succeeded);
                    let rev = resp.header.unwrap().revision;
                    live.remove(&key);
                    log.push((rev, key, None));
                    rev
                }
                Some(modr) => {
                    let value = win_value(i, step);
                    let resp = srv.cas_update(&key, modr, &value, 0).await.unwrap();
                    assert!(resp.succeeded);
                    let rev = resp.header.unwrap().revision;
                    live.insert(key.clone(), rev);
                    log.push((rev, key, Some(value)));
                    rev
                }
                None => {
                    let value = win_value(i, step);
                    let rev = srv.cas_create(&key, &value).await.unwrap();
                    live.insert(key.clone(), rev);
                    log.push((rev, key, Some(value)));
                    rev
                }
            };
            published.send_replace(rev);
            step += 1;
        }
        log
    };
    let req = RangeRequest {
        key: Bytes::from_static(prefix),
        range_end: Bytes::from(end),
        ..Default::default()
    };
    let reader = async {
        bounded("initial commit", latest.wait_for(|r| *r > 0))
            .await
            .unwrap();
        let mut reads = Vec::new();
        let mut interleaved = false;
        for _ in 0..3 {
            let lower = *latest.borrow();
            let full = srv.range(req.clone()).await.unwrap();
            let rev = full.header.unwrap().revision;
            assert!(rev >= lower);
            interleaved |= *latest.borrow() > rev;
            assert!(!full.more);
            assert_eq!(full.count, full.kvs.len() as i64);
            reads.push((rev, full.kvs));

            let request = RangeRequest {
                limit: 150,
                ..req.clone()
            };
            let lower = *latest.borrow();
            let first = srv.range(request.clone()).await.unwrap();
            let snap = first.header.unwrap().revision;
            assert!(snap >= lower && first.more);
            bounded("write after page one", latest.wait_for(|r| *r > snap))
                .await
                .unwrap();
            reads.push((snap, collect_pages(&srv, request, first, total).await));
        }
        assert!(interleaved, "no newer commit during any full list");
        stop.store(true, std::sync::atomic::Ordering::Release);
        reads
    };

    let (log, reads) = tokio::join!(writer, reader);

    for (revision, kvs) in reads {
        win_assert(&kvs, &win_apply(&base, &log, revision));
    }
    let mid = log[log.len() / 2].0;
    assert_window_history(
        &srv,
        RangeRequest {
            revision: mid,
            ..req
        },
        &win_apply(&base, &log, mid),
    )
    .await;
    srv.shutdown().await;
}

#[tokio::test]
async fn test_maximum_encoded_txn() {
    let mut cfg = test_config(random_cluster());
    let limit = 4 * 1024 * 1024;
    cfg.server.max_request_bytes = limit;
    let srv = TestServer::start_with_config(cfg).await;
    let mut key = b"/registry/services/specs/default/".to_vec();
    key.resize(8192, b'k');
    let key = Bytes::from(key);
    let create = |value| TxnRequest {
        compare: vec![Compare {
            key: key.clone(),
            result: CompareResult::Equal as i32,
            target: CompareTarget::Mod as i32,
            target_union: Some(TargetUnion::ModRevision(0)),
            ..Default::default()
        }],
        success: vec![RequestOp {
            request: Some(OpRequest::RequestPut(PutRequest {
                key: key.clone(),
                value,
                ..Default::default()
            })),
        }],
        failure: vec![],
    };
    let data = Bytes::from(vec![0x42; limit]);
    let overhead = create(data.clone()).encoded_len() - limit;
    let value = data.slice(..limit - overhead);
    let request = create(value.clone());
    assert_eq!(request.encoded_len(), limit);

    let result = srv.txn(request).await.unwrap();
    let stored = srv.get(&key, 0).await.unwrap().1.unwrap();

    assert!(result.succeeded);
    assert_eq!(stored.mod_revision, result.header.unwrap().revision);
    assert_eq!(stored.value, value);
    srv.shutdown().await;
}

#[tokio::test]
async fn test_oversized_request() {
    let mut cfg = test_config(random_cluster());
    cfg.server.max_request_bytes = 64 * 1024;
    let srv = TestServer::start_with_config(cfg).await;

    let too_large = vec![0x42u8; 64 * 1024 + 1];
    let err = srv
        .cas_create(b"/registry/secrets/default/huge", &too_large)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "etcdserver: request is too large");

    let framed_edge = vec![0x42u8; 64 * 1024 - 2];
    let framed_err = srv.cas_create(b"k", &framed_edge).await.unwrap_err();
    assert_eq!(framed_err.code(), Code::InvalidArgument);
    assert_eq!(framed_err.message(), "etcdserver: request is too large");

    assert!(srv.get(b"k", 0).await.unwrap().1.is_none());
    assert!(
        srv.get(b"/registry/secrets/default/huge", 0)
            .await
            .unwrap()
            .1
            .is_none()
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn test_max_key_continuation() {
    let srv = TestServer::start().await;
    let mut max_key = b"/registry/pods/".to_vec();
    max_key.resize(8192, b'a');
    let mut next_key = max_key.clone();
    *next_key.last_mut().unwrap() = b'b';

    srv.cas_create(&max_key, b"v1").await.unwrap();
    srv.cas_create(&next_key, b"v2").await.unwrap();

    let over_key = {
        let mut k = max_key.clone();
        k.push(b'z');
        k
    };
    let key_err = srv.cas_create(&over_key, b"v").await.unwrap_err();
    assert_eq!(key_err.code(), Code::InvalidArgument);

    let prefix = b"/registry/pods/";
    let end = prefix_end(prefix);
    let page1 = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page1.kvs.len(), 1);
    assert!(page1.more);
    assert_eq!(page1.count, 2);
    assert_eq!(page1.kvs[0].key, max_key);

    let mut cont = page1.kvs[0].key.to_vec();
    cont.push(0);
    let page2 = srv
        .range(RangeRequest {
            key: Bytes::from(cont),
            range_end: Bytes::from(end),
            revision: page1.header.unwrap().revision,
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page2.kvs.len(), 1);
    assert_eq!(page2.count, 1);
    assert!(!page2.more);
    assert_eq!(page2.kvs[0].key.as_ref(), next_key.as_slice());

    srv.shutdown().await;
}
