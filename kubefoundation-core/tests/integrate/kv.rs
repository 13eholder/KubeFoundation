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

use crate::{TestServer, prefix_end, random_cluster, test_config};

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
async fn test_kv_crud_and_cas() {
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
    let Some(OpResponse::ResponseRange(else_get)) = stale.responses[0].response.as_ref() else {
        panic!("expected else-get range response");
    };
    assert_eq!(else_get.kvs.len(), 1);
    assert_eq!(else_get.kvs[0].value, b"v1".as_slice());
    assert_eq!(else_get.kvs[0].mod_revision, r1);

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

    let ver_ok = srv
        .txn(TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Version as i32,
                key: Bytes::from_static(key),
                target_union: Some(TargetUnion::Version(2)),
                range_end: Bytes::new(),
            }],
            success: vec![RequestOp {
                request: Some(OpRequest::RequestPut(PutRequest {
                    key: Bytes::from_static(key),
                    value: Bytes::new(),
                    ..Default::default()
                })),
            }],
            failure: vec![],
        })
        .await
        .unwrap();
    assert!(ver_ok.succeeded);
    let r3 = ver_ok.header.unwrap().revision;
    let (_, kv3) = srv.get(key, 0).await.unwrap();
    let kv3 = kv3.unwrap();
    assert!(kv3.value.is_empty());
    assert_eq!(kv3.version, 3);

    let del = srv.cas_delete(key, r3).await.unwrap();
    assert!(del.succeeded);
    assert!(srv.get(key, 0).await.unwrap().1.is_none());

    let r5 = srv.cas_create(key, b"reborn").await.unwrap();
    let (_, kv5) = srv.get(key, 0).await.unwrap();
    let kv5 = kv5.unwrap();
    assert_eq!(kv5.create_revision, r5);
    assert_eq!(kv5.mod_revision, r5);
    assert_eq!(kv5.version, 1);

    let mut winners = 0usize;
    let mut tasks = Vec::new();
    for idx in 0..8usize {
        let mut client = srv.kv();
        tasks.push(tokio::spawn(async move {
            client
                .txn(TxnRequest {
                    compare: vec![Compare {
                        result: CompareResult::Equal as i32,
                        target: CompareTarget::Mod as i32,
                        key: Bytes::from_static(b"/registry/pods/default/race"),
                        target_union: Some(TargetUnion::ModRevision(0)),
                        range_end: Bytes::new(),
                    }],
                    success: vec![RequestOp {
                        request: Some(OpRequest::RequestPut(PutRequest {
                            key: Bytes::from_static(b"/registry/pods/default/race"),
                            value: Bytes::from(format!("winner-{idx}")),
                            ..Default::default()
                        })),
                    }],
                    failure: vec![],
                })
                .await
                .unwrap()
                .into_inner()
                .succeeded
        }));
    }
    for task in tasks {
        if task.await.unwrap() {
            winners += 1;
        }
    }
    assert_eq!(winners, 1);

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
async fn test_historical_read_and_compact() {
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

    let far_future = i64::MAX / 2;
    let future_err = srv.get(key, far_future).await.unwrap_err();
    assert_eq!(future_err.code(), Code::OutOfRange);
    let end = prefix_end(key);
    let (header, count) = srv.count(key, &end, r1).await.unwrap();
    assert!(header >= r5);
    assert_eq!(count, 1);
    for (limit, count_only) in [(0, true), (0, false), (1, false)] {
        let err = srv
            .range(RangeRequest {
                key: Bytes::from_static(key),
                range_end: Bytes::copy_from_slice(&end),
                revision: far_future,
                limit,
                count_only,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::OutOfRange);
    }

    let compact_future = srv.compact(far_future, false).await.unwrap_err();
    assert_eq!(compact_future.code(), Code::OutOfRange);

    srv.compact(r4, true).await.unwrap();
    let compacted_err = srv.get(key, r2).await.unwrap_err();
    assert_eq!(compacted_err.code(), Code::OutOfRange);
    assert_eq!(
        srv.get(key, r4).await.unwrap().1.unwrap().value,
        b"v4".as_slice()
    );

    let compact_again = srv.compact(r2, false).await.unwrap_err();
    assert_eq!(compact_again.code(), Code::OutOfRange);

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

#[tokio::test]
async fn test_range_pagination_and_tombstones() {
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

    let first_page = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            limit: 6,
            ..Default::default()
        })
        .await
        .unwrap();
    let snap_rev = first_page.header.unwrap().revision;
    assert_eq!(first_page.kvs.len(), 6);
    assert!(first_page.more);

    let r_after = srv
        .cas_create(b"/registry/pods/page/k99", b"late")
        .await
        .unwrap();
    assert!(r_after > snap_rev);

    let mut collected: Vec<String> = first_page
        .kvs
        .iter()
        .map(|kv| String::from_utf8(kv.key.to_vec()).unwrap())
        .collect();
    let mut cursor = first_page.kvs.last().unwrap().key.to_vec();
    cursor.push(0);

    loop {
        let page = srv
            .range(RangeRequest {
                key: Bytes::from(cursor),
                range_end: Bytes::from(end.clone()),
                revision: snap_rev,
                limit: 6,
                ..Default::default()
            })
            .await
            .unwrap();
        for kv in &page.kvs {
            collected.push(String::from_utf8(kv.key.to_vec()).unwrap());
        }
        if !page.more {
            break;
        }
        cursor = page.kvs.last().unwrap().key.to_vec();
        cursor.push(0);
    }

    let expected: Vec<String> = (0..25usize)
        .filter(|i| i % 3 != 1)
        .map(|i| format!("/registry/pods/page/k{i:02}"))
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

    for i in [0, 2, 3, 5, 6] {
        let (key, rev) = &revs[i];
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
    assert_eq!(small.count, expected.len() as i64 + 1 - 5);
    assert!(small.more);
    assert_eq!(small.kvs.len(), 1);
    assert_eq!(small.kvs[0].key, revs[8].0.as_bytes());

    srv.compact(r_after, false).await.unwrap();
    let err = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end),
            revision: snap_rev,
            limit: 6,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::OutOfRange);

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
        let mut tasks = Vec::with_capacity(chunk_end - chunk_start);
        for i in chunk_start..chunk_end {
            let mut client = srv.kv();
            let key = Bytes::from(make_key(i));
            let val = Bytes::from(make_val(i, b'a'));
            tasks.push(tokio::spawn(async move {
                let resp = client
                    .txn(TxnRequest {
                        compare: vec![Compare {
                            result: CompareResult::Equal as i32,
                            target: CompareTarget::Mod as i32,
                            key: key.clone(),
                            target_union: Some(TargetUnion::ModRevision(0)),
                            range_end: Bytes::new(),
                        }],
                        success: vec![RequestOp {
                            request: Some(OpRequest::RequestPut(PutRequest {
                                key,
                                value: val,
                                ..Default::default()
                            })),
                        }],
                        failure: vec![],
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert!(resp.succeeded);
                (i, resp.header.unwrap().revision)
            }));
        }
        for task in tasks {
            let (i, rev) = task.await.unwrap();
            mod_revs[i] = rev;
        }
    }

    let to_delete: Vec<usize> = (0..total_initial)
        .filter(|&i| i >= tail_start || i % 2 == 1)
        .collect();
    for chunk in to_delete.chunks(32) {
        let mut tasks = Vec::with_capacity(chunk.len());
        for &i in chunk {
            let mut client = srv.kv();
            let key = Bytes::from(make_key(i));
            let expected_mod = mod_revs[i];
            tasks.push(tokio::spawn(async move {
                let resp = client
                    .txn(TxnRequest {
                        compare: vec![Compare {
                            result: CompareResult::Equal as i32,
                            target: CompareTarget::Mod as i32,
                            key: key.clone(),
                            target_union: Some(TargetUnion::ModRevision(expected_mod)),
                            range_end: Bytes::new(),
                        }],
                        success: vec![RequestOp {
                            request: Some(OpRequest::RequestDeleteRange(
                                kubefoundation_proto::etcdserverpb::DeleteRangeRequest {
                                    key,
                                    ..Default::default()
                                },
                            )),
                        }],
                        failure: vec![],
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert!(resp.succeeded);
                (i, resp.header.unwrap().revision)
            }));
        }
        for task in tasks {
            let (i, rev) = task.await.unwrap();
            mod_revs[i] = rev;
        }
    }

    let mut snap_expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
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
        snap_expected.push((key.into_bytes(), val));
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

    let full_hist = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            revision: snap_rev,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!full_hist.more);
    assert_eq!(full_hist.count, snap_expected.len() as i64);
    assert_eq!(full_hist.kvs.len(), snap_expected.len());
    for (kv, (exp_k, exp_v)) in full_hist.kvs.iter().zip(snap_expected.iter()) {
        assert_eq!(kv.key.as_ref(), exp_k.as_slice());
        assert_eq!(kv.value.as_ref(), exp_v.as_slice());
    }

    let keys_only_hist = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            revision: snap_rev,
            keys_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!keys_only_hist.more);
    assert_eq!(keys_only_hist.count, snap_expected.len() as i64);
    assert_eq!(keys_only_hist.kvs.len(), snap_expected.len());
    assert!(keys_only_hist.kvs.iter().all(|kv| kv.value.is_empty()));

    let (_, hist_count) = srv.count(prefix, &end, snap_rev).await.unwrap();
    assert_eq!(hist_count, snap_expected.len() as i64);

    let exact_limit_page = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            revision: snap_rev,
            limit: snap_expected.len() as i64,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!exact_limit_page.more);
    assert_eq!(exact_limit_page.count, snap_expected.len() as i64);
    assert_eq!(exact_limit_page.kvs.len(), snap_expected.len());

    let page_limit = 130i64;
    let mut cursor = prefix.to_vec();
    let mut paged_kvs = Vec::new();
    loop {
        let expected_rem = (snap_expected.len() - paged_kvs.len()) as i64;
        let page = srv
            .range(RangeRequest {
                key: Bytes::from(cursor),
                range_end: Bytes::from(end.clone()),
                revision: snap_rev,
                limit: page_limit,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.count, expected_rem);
        for kv in &page.kvs {
            paged_kvs.push((kv.key.to_vec(), kv.value.to_vec()));
        }
        if !page.more {
            break;
        }
        assert_eq!(page.kvs.len() as i64, page_limit);
        cursor = page.kvs.last().unwrap().key.to_vec();
        cursor.push(0);
    }
    assert_eq!(paged_kvs, snap_expected);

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
    }
}

#[tokio::test]
async fn test_range_window_snapshot() {
    let mut cfg = test_config(random_cluster());
    cfg.mvcc.scan_batch = 16;
    cfg.mvcc.scan_concurrency = 4;
    cfg.mvcc.value_cache_bytes = 64 * 1024;
    cfg.mvcc.commit_cache_entries = 64;
    let srv = std::sync::Arc::new(TestServer::start_with_config(cfg).await);
    let prefix = b"/registry/pods/win/";
    let end = prefix_end(prefix);
    let total = 700usize;
    let pad = "w".repeat(900);
    let key_of = |i: usize| format!("/registry/pods/win/{pad}/k{i:04}").into_bytes();

    let mut base = std::collections::BTreeMap::new();
    for chunk_start in (0..total).step_by(32) {
        let chunk_end = (chunk_start + 32).min(total);
        let mut tasks = Vec::with_capacity(chunk_end - chunk_start);
        for i in chunk_start..chunk_end {
            let srv = std::sync::Arc::clone(&srv);
            let key = key_of(i);
            let value = win_value(i, 0);
            tasks.push(tokio::spawn(async move {
                let rev = srv.cas_create(&key, &value).await.unwrap();
                (key, value, rev)
            }));
        }
        for task in tasks {
            let (key, value, rev) = task.await.unwrap();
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

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writes_done = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let latest_rev = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
    let writer = {
        let srv = std::sync::Arc::clone(&srv);
        let stop = std::sync::Arc::clone(&stop);
        let writes_done = std::sync::Arc::clone(&writes_done);
        let latest_rev = std::sync::Arc::clone(&latest_rev);
        let keys: Vec<Vec<u8>> = (0..total).map(&key_of).collect();
        let mut live: std::collections::BTreeMap<Vec<u8>, i64> =
            base.iter().map(|(k, st)| (k.clone(), st.modr)).collect();
        tokio::spawn(async move {
            let mut ready_tx = Some(ready_tx);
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
                latest_rev.fetch_max(rev, std::sync::atomic::Ordering::Release);
                writes_done.fetch_add(1, std::sync::atomic::Ordering::Release);
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(());
                }
                step += 1;
            }
            log
        })
    };

    if ready_rx.await.is_err() {
        writer.await.unwrap();
        panic!("writer exited before first commit");
    }

    let mut lists = Vec::new();
    let mut pages = Vec::new();
    let mut interleaved_lists = 0usize;
    for _ in 0..3 {
        let w_before = writes_done.load(std::sync::atomic::Ordering::Acquire);
        let started = tokio::time::Instant::now();
        let full = srv
            .range(RangeRequest {
                key: Bytes::from_static(prefix),
                range_end: Bytes::from(end.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        let elapsed = started.elapsed();
        let w_after = writes_done.load(std::sync::atomic::Ordering::Acquire);
        let rev_after = latest_rev.load(std::sync::atomic::Ordering::Acquire);
        assert!(!full.more);
        assert_eq!(full.count, full.kvs.len() as i64);
        let full_rev = full.header.as_ref().unwrap().revision;
        if elapsed >= std::time::Duration::from_millis(5)
            && w_after > w_before
            && rev_after > full_rev
        {
            interleaved_lists += 1;
        }
        lists.push(full);

        let first = srv
            .range(RangeRequest {
                key: Bytes::from_static(prefix),
                range_end: Bytes::from(end.clone()),
                limit: 150,
                ..Default::default()
            })
            .await
            .unwrap();
        let snap = first.header.as_ref().unwrap().revision;
        let mut kvs = first.kvs.clone();
        let mut more = first.more;
        let mut counts = vec![(first.count, first.kvs.len())];
        while more {
            let mut cursor = kvs.last().unwrap().key.to_vec();
            cursor.push(0);
            let page = srv
                .range(RangeRequest {
                    key: Bytes::from(cursor),
                    range_end: Bytes::from(end.clone()),
                    revision: snap,
                    limit: 150,
                    ..Default::default()
                })
                .await
                .unwrap();
            counts.push((page.count, page.kvs.len()));
            more = page.more;
            kvs.extend(page.kvs);
        }
        pages.push((snap, kvs, counts));
    }

    stop.store(true, std::sync::atomic::Ordering::Release);
    let log = writer.await.unwrap();
    assert!(!log.is_empty());
    assert!(interleaved_lists > 0);

    for full in &lists {
        let rev = full.header.as_ref().unwrap().revision;
        win_assert(&full.kvs, &win_apply(&base, &log, rev));
    }
    for (snap, kvs, counts) in &pages {
        let expected = win_apply(&base, &log, *snap);
        win_assert(kvs, &expected);
        let mut seen = 0usize;
        for (count, len) in counts {
            assert_eq!(*count, (expected.len() - seen) as i64);
            seen += len;
        }
    }

    let mid = log[log.len() / 2].0;
    let expected_mid = win_apply(&base, &log, mid);
    let hist = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            revision: mid,
            ..Default::default()
        })
        .await
        .unwrap();
    win_assert(&hist.kvs, &expected_mid);
    let keys_only = srv
        .range(RangeRequest {
            key: Bytes::from_static(prefix),
            range_end: Bytes::from(end.clone()),
            revision: mid,
            keys_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(keys_only.kvs.len(), expected_mid.len());
    assert!(keys_only.kvs.iter().all(|kv| kv.value.is_empty()));
    let (_, hist_count) = srv.count(prefix, &end, mid).await.unwrap();
    assert_eq!(hist_count, expected_mid.len() as i64);
    for (key, st) in expected_mid.iter().step_by(23) {
        let (_, kv) = srv.get(key, mid).await.unwrap();
        assert_eq!(kv.unwrap().value.as_ref(), st.value.as_slice());
    }

    std::sync::Arc::try_unwrap(srv)
        .ok()
        .expect("server still shared")
        .shutdown()
        .await;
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
async fn test_request_size_limits() {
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
    assert!(!page2.more);
    assert_eq!(page2.kvs[0].key.as_ref(), next_key.as_slice());

    srv.shutdown().await;
}
