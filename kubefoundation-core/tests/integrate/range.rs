use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::command::{KeySpan, RangeQuery};
use crate::config::{LeaseConfig, MvccConfig};
use crate::fdb::{TxBudget, WriteStep};
use crate::layout::{CHUNK_SIZE, decode_i64, encode_i64};
use crate::metrics::TxOp;
use crate::mvcc::{ExpiredLease, RevokeStep};
use crate::util::continue_key;

#[tokio::test]
async fn test_counter() {
    let store = new_store().await;
    let keys: [&[u8]; 7] = [
        b"/registry/pods/default/a",
        b"/registry/pods/default/b",
        b"/registry/pods/kube-system/c",
        b"/registry/namespaces/default",
        b"/registry/services/specs/default/kubernetes",
        b"/registry/apps.example.com/widgets/default/w1",
        b"/registry/apps.example.com/widgets/other/w2",
    ];
    for key in keys {
        store.cas_txn(put_txn(key, b"x", 0)).await.unwrap();
    }

    let tx = store.cluster.db.tx(TxOp::TxnCas).expect("transaction");
    let root = tx
        .get(&store.cluster.layout.pack_counter_key(b"/"), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_i64(&root, b"/").unwrap(), 7);
    let pods = tx
        .get(&store.cluster.layout.pack_counter_key(b"/pods/"), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_i64(&pods, b"/pods/").unwrap(), 3);
    let pods_default = tx
        .get(
            &store.cluster.layout.pack_counter_key(b"/pods/default/"),
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_i64(&pods_default, b"/pods/default/").unwrap(), 2);
    let pods_kube_system = tx
        .get(
            &store.cluster.layout.pack_counter_key(b"/pods/kube-system/"),
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_i64(&pods_kube_system, b"/pods/kube-system/").unwrap(),
        1
    );
    let namespaces = tx
        .get(
            &store.cluster.layout.pack_counter_key(b"/namespaces/"),
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_i64(&namespaces, b"/namespaces/").unwrap(), 1);
    assert!(
        tx.get(
            &store
                .cluster
                .layout
                .pack_counter_key(b"/namespaces/default/"),
            false
        )
        .await
        .unwrap()
        .is_none()
    );
    let services_default = tx
        .get(
            &store
                .cluster
                .layout
                .pack_counter_key(b"/services/specs/default/"),
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_i64(&services_default, b"/services/specs/default/").unwrap(),
        1
    );
    let widgets = tx
        .get(
            &store
                .cluster
                .layout
                .pack_counter_key(b"/apps.example.com/widgets/"),
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_i64(&widgets, b"/apps.example.com/widgets/").unwrap(),
        2
    );
    let widgets_default = tx
        .get(
            &store
                .cluster
                .layout
                .pack_counter_key(b"/apps.example.com/widgets/default/"),
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_i64(&widgets_default, b"/apps.example.com/widgets/default/").unwrap(),
        1
    );
    assert!(
        tx.get(&store.cluster.layout.pack_counter_key(b"/empty/"), false)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_fast_path_count() {
    let store = new_store().await;
    let k1 = b"/registry/pods/default/a";
    let r1 = store.cas_txn(put_txn(k1, b"x", 0)).await.unwrap().revision;
    let r1_update = store
        .cas_txn(put_txn(k1, b"x2", r1))
        .await
        .unwrap()
        .revision;
    store
        .cas_txn(put_txn(b"/registry/pods/default/b", b"y", 0))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(b"/registry/pods/kube-system/c", b"z", 0))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(b"/registry/namespaces/default", b"ns", 0))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(
            b"/registry/services/specs/default/kubernetes",
            b"svc",
            0,
        ))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(
            b"/registry/apps.example.com/widgets/default/w1",
            b"w",
            0,
        ))
        .await
        .unwrap();

    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 3);
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/pods/default/",
                b"/registry/pods/default0",
                0,
            ))
            .await
            .unwrap()
            .count,
        2
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/pods/kube-system/",
                b"/registry/pods/kube-system0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/pods/missing/",
                b"/registry/pods/missing0",
                0,
            ))
            .await
            .unwrap()
            .count,
        0
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/namespaces/",
                b"/registry/namespaces0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/namespaces/default/",
                b"/registry/namespaces/default0",
                0,
            ))
            .await
            .unwrap()
            .count,
        0
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/services/specs/",
                b"/registry/services/specs0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/services/specs/default/",
                b"/registry/services/specs/default0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/apps.example.com/widgets/default/",
                b"/registry/apps.example.com/widgets/default0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );

    let r_before_del = store
        .cas_txn(delete_txn(k1, r1_update))
        .await
        .unwrap()
        .revision;
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 2);
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/pods/default/",
                b"/registry/pods/default0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/pods/default/",
                b"/registry/pods/default0",
                r_before_del - 1,
            ))
            .await
            .unwrap()
            .count,
        2
    );

    let store = Arc::new(store);
    let lessor = new_lessor(Arc::clone(&store));
    let (lease_id, _) = lessor.grant(5).await.unwrap();
    store
        .cas_txn(leased_put(
            b"/registry/pods/default/leased",
            b"lv",
            0,
            lease_id,
        ))
        .await
        .unwrap();
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 3);
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/pods/default/",
                b"/registry/pods/default0",
                0,
            ))
            .await
            .unwrap()
            .count,
        2
    );
    let expiry_ms = lease_record(&store, lease_id).await.unwrap().expire_at_ms;
    let mut lease = ExpiredLease::for_test(lease_id, expiry_ms);
    while store
        .revoke_lease_step(&mut lease, 256, LeaseConfig::default().revoke_page_bytes)
        .await
        .unwrap()
        == RevokeStep::Continue
    {}
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 2);
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/pods/default/",
                b"/registry/pods/default0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );
}

#[tokio::test]
async fn test_range_limit_tombstones() {
    let store = new_store().await;
    let mut expected = Vec::new();
    for index in 0..32 {
        let key = format!("/registry/pods/mixed-{index:02}");
        let len = [0, 1, CHUNK_SIZE, CHUNK_SIZE + 1, CHUNK_SIZE * 3 + 1][index % 5];
        let value = vec![index as u8; len];
        let written = store
            .cas_txn(put_txn(key.as_bytes(), &value, 0))
            .await
            .unwrap();
        if index % 3 == 0 {
            store
                .cas_txn(delete_txn(key.as_bytes(), written.revision))
                .await
                .unwrap();
        } else {
            expected.push((Bytes::from(key), Bytes::from(value), written.revision));
        }
    }
    let current = store.range(pods_query(false, 7)).await.unwrap();
    assert_eq!(current.count, expected.len() as i64);
    assert!(current.more);
    assert_eq!(current.kvs.len(), 7);
    for (kv, (key, value, revision)) in current.kvs.iter().zip(&expected) {
        assert_eq!(&kv.key, key);
        assert_eq!(&kv.value, value);
        assert_eq!(kv.mod_revision, *revision);
    }

    for (key, _, revision) in &expected {
        store.cas_txn(delete_txn(key, *revision)).await.unwrap();
        store.cas_txn(put_txn(key, b"new", 0)).await.unwrap();
    }
    let historical = store
        .range(RangeQuery::Page {
            span: pods_span(),
            revision: current.revision,
            limit: 7,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(historical.count, current.count);
    assert!(historical.more);
    assert_eq!(historical.kvs, current.kvs);
    let keys = store
        .range(RangeQuery::Page {
            span: pods_span(),
            revision: current.revision,
            limit: 7,
            keys_only: true,
        })
        .await
        .unwrap();
    assert_eq!(keys.count, current.count);
    assert!(keys.more);
    assert_eq!(keys.kvs.len(), current.kvs.len());
    for (key, original) in keys.kvs.iter().zip(&current.kvs) {
        assert_eq!(key.key, original.key);
        assert!(key.value.is_empty());
        assert_eq!(key.mod_revision, original.mod_revision);
    }
}

#[tokio::test]
async fn test_pagination() {
    let store = new_store().await;
    let mut expected = vec![];
    for i in 0..1001 {
        let key = format!("/registry/pods/p{i:04}");
        let value = format!("original-{i}");
        let out = store
            .cas_txn(put_txn(key.as_bytes(), value.as_bytes(), 0))
            .await
            .unwrap();
        expected.push((Bytes::from(key), Bytes::from(value), out.revision));
    }
    let keys = store
        .range(RangeQuery::List {
            span: pods_span(),
            revision: 0,
            keys_only: true,
        })
        .await
        .unwrap();
    assert_eq!(keys.count, expected.len() as i64);
    assert_eq!(keys.kvs.len(), expected.len());
    assert!(!keys.more);
    for (kv, (key, _, _)) in keys.kvs.iter().zip(&expected) {
        assert_eq!(&kv.key, key);
        assert!(kv.value.is_empty());
    }
    let count = store.range(pods_query(true, 0)).await.unwrap();
    assert_eq!(count.count, expected.len() as i64);
    assert!(count.kvs.is_empty());
    assert!(!count.more);
    let mut collected = vec![];
    let mut revision = 0;
    let mut remaining = 1001i64;
    let mut cursor = Bytes::from_static(b"/registry/pods/");
    loop {
        let page = RangeQuery::Page {
            span: KeySpan::Range {
                start: cursor,
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision,
            limit: 500,
            keys_only: false,
        };
        let res = store.range(page).await.unwrap();
        assert_eq!(res.count, remaining);
        assert_eq!(res.kvs.len() as i64, remaining.min(500));
        if revision == 0 {
            revision = res.revision;
            store
                .cas_txn(put_txn(&expected[600].0, b"updated", expected[600].2))
                .await
                .unwrap();
            store
                .cas_txn(delete_txn(&expected[700].0, expected[700].2))
                .await
                .unwrap();
            store
                .cas_txn(delete_txn(&expected[800].0, expected[800].2))
                .await
                .unwrap();
            store
                .cas_txn(put_txn(&expected[800].0, b"recreated", 0))
                .await
                .unwrap();
            store
                .cas_txn(put_txn(b"/registry/pods/p1001", b"new", 0))
                .await
                .unwrap();
        }
        assert!(res.revision >= revision);
        remaining -= res.kvs.len() as i64;
        collected.extend(res.kvs);
        if !res.more {
            break;
        }
        cursor = continue_key(&collected.last().unwrap().key);
    }
    assert_eq!(collected.len(), expected.len());
    for (kv, (key, value, rev)) in collected.iter().zip(expected) {
        assert_eq!(kv.key, key);
        assert_eq!(kv.value, value);
        assert_eq!(kv.mod_revision, rev);
        assert_eq!(kv.create_revision, rev);
        assert_eq!(kv.version, 1);
    }
}

#[tokio::test]
async fn test_pagination_cache() {
    let store = new_store().await;
    let mut keys = Vec::with_capacity(600);
    for i in 0..600 {
        let key = Bytes::from(format!("/registry/pods/c{i:04}"));
        let res = store
            .cas_txn(put_txn(&key, format!("v{i}").as_bytes(), 0))
            .await
            .unwrap();
        assert!(res.succeeded);
        keys.push((key, res.revision));
    }

    let first = store.range(pods_query(false, 300)).await.unwrap();
    assert_eq!(first.count, 600);
    assert_eq!(first.kvs.len(), 300);
    assert!(first.more);
    let rev = first.revision;
    let next_cursor = continue_key(&first.kvs.last().unwrap().key);

    store
        .cas_txn(put_txn(b"/registry/pods/c9999", b"late", 0))
        .await
        .unwrap();
    store
        .cas_txn(delete_txn(&keys[450].0, keys[450].1))
        .await
        .unwrap();

    let exact = RangeQuery::Page {
        span: KeySpan::Range {
            start: next_cursor.clone(),
            end: Bytes::from_static(b"/registry/pods0"),
        },
        revision: rev,
        limit: 300,
        keys_only: false,
    };
    let exact_res = store.range(exact.clone()).await.unwrap();
    assert_eq!(exact_res.count, 300);
    assert_eq!(exact_res.kvs.len(), 300);
    assert!(!exact_res.more);

    let retry_res = store.range(exact).await.unwrap();
    assert_eq!(retry_res.count, 300);
    assert_eq!(retry_res.kvs.len(), 300);
    assert!(!retry_res.more);

    let mid = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: next_cursor,
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: rev,
            limit: 200,
            keys_only: true,
        })
        .await
        .unwrap();
    assert_eq!(mid.count, 300);
    assert_eq!(mid.kvs.len(), 200);
    assert!(mid.more);
    assert!(mid.kvs.iter().all(|kv| kv.value.is_empty()));

    let tail = RangeQuery::Page {
        span: KeySpan::Range {
            start: continue_key(&mid.kvs.last().unwrap().key),
            end: Bytes::from_static(b"/registry/pods0"),
        },
        revision: rev,
        limit: 200,
        keys_only: false,
    };
    let tail_res = store.range(tail.clone()).await.unwrap();
    assert_eq!(tail_res.count, 100);
    assert_eq!(tail_res.kvs.len(), 100);
    assert!(!tail_res.more);

    let compact_target = store.current_revision().await.unwrap();
    store.compact(compact_target).await.unwrap();
    let err = store.range(tail).await.unwrap_err();
    assert!(matches!(err, Error::Compacted));
}

#[tokio::test]
async fn test_counter_root() {
    let store = new_store().await;
    let root_count = || RangeQuery::Count {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/"),
            end: Bytes::from_static(b"/registry0"),
        },
        revision: 0,
    };
    let root_list = |limit: i64| {
        let span = KeySpan::Range {
            start: Bytes::from_static(b"/registry/"),
            end: Bytes::from_static(b"/registry0"),
        };
        if limit == 0 {
            RangeQuery::List {
                span,
                revision: 0,
                keys_only: false,
            }
        } else {
            RangeQuery::Page {
                span,
                revision: 0,
                limit,
                keys_only: false,
            }
        }
    };

    let empty = store.range(root_count()).await.unwrap();
    assert_eq!(empty.count, 0);
    assert!(empty.kvs.is_empty());
    assert!(!empty.more);
    let empty_list = store.range(root_list(10)).await.unwrap();
    assert_eq!(empty_list.count, 0);
    assert!(empty_list.kvs.is_empty());
    assert!(!empty_list.more);

    store
        .cas_txn(put_txn(b"/registry/pods/default/p1", b"v1", 0))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(b"/registry/services/specs/default/s1", b"v2", 0))
        .await
        .unwrap();
    let compact_rev = store
        .cas_txn(put_txn(b"/registry/compact_rev_key", b"1", 0))
        .await
        .unwrap()
        .revision;

    let counted = store.range(root_count()).await.unwrap();
    assert_eq!(counted.count, 3);
    assert!(counted.kvs.is_empty());
    let listed = store.range(root_list(2)).await.unwrap();
    assert_eq!(listed.count, 3);
    assert!(listed.more);
    assert_eq!(listed.kvs.len(), 2);

    store
        .cas_txn(delete_txn(b"/registry/compact_rev_key", compact_rev))
        .await
        .unwrap();
    assert_eq!(store.range(root_count()).await.unwrap().count, 2);

    let pad = "x".repeat(180);
    let mut churn = Vec::new();
    for i in 0..1600 {
        churn.push(format!("/registry/pods/ns-{i:04}-{pad}/pod"));
    }
    for chunk in churn.chunks(200) {
        let entries: Vec<(&[u8], &[u8])> = chunk
            .iter()
            .map(|k| (k.as_bytes(), b"x".as_slice()))
            .collect();
        write_multi_put(&store, &entries).await;
    }
    for chunk in churn.chunks(200) {
        store
            .write_events(TxOp::TxnCas, TxBudget::Op, chunk, |mvcc, keys, txn| {
                Box::pin(async move {
                    let (rv, latests, prev_kvs) = {
                        let tx = txn.tx();
                        let (rv, ()) = futures::try_join!(
                            async { tx.get_read_version().await.map_err(Error::from) },
                            mvcc.fence_leader(tx),
                        )?;
                        let mut latests = Vec::with_capacity(keys.len());
                        let mut prev_kvs = Vec::with_capacity(keys.len());
                        for key in keys {
                            let raw = tx
                                .get(&mvcc.cluster.layout.pack_latest_key(key.as_bytes()), false)
                                .await?
                                .unwrap();
                            let latest = crate::layout::LatestRecord::decode(&raw, key.as_bytes())?;
                            let prev_kv = mvcc
                                .read_prev_kv(tx, &Bytes::copy_from_slice(key.as_bytes()), &latest)
                                .await?;
                            latests.push(latest);
                            prev_kvs.push(prev_kv);
                        }
                        (rv, latests, prev_kvs)
                    };
                    txn.set_read_version(rv);
                    for ((key, latest), prev_kv) in keys.iter().zip(latests).zip(prev_kvs) {
                        txn.delete(&Bytes::copy_from_slice(key.as_bytes()), &latest, prev_kv)?;
                    }
                    Ok(WriteStep::Commit(()))
                })
            })
            .await
            .unwrap();
    }
    store
        .cas_txn(put_txn(b"/registry/z-final/item", b"v3", 0))
        .await
        .unwrap();

    let tx = store.cluster.db.tx(TxOp::RangeCounter).unwrap();
    let root_raw = tx
        .get(&store.cluster.layout.pack_counter_key(b"/"), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_i64(&root_raw, b"/").unwrap(), 3);

    let after_churn = store.range(root_count()).await.unwrap();
    assert_eq!(after_churn.count, 3);
    let full = store.range(root_list(0)).await.unwrap();
    assert_eq!(full.count, 3);
    assert_eq!(full.kvs.len(), 3);
    assert!(!full.more);
    assert_eq!(full.kvs[2].key.as_ref(), b"/registry/z-final/item");
}

#[tokio::test]
async fn test_counter_data_loss() {
    let store = new_store().await;
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store.cluster.layout.pack_counter_key(b"/pods/"),
        &encode_i64(-1),
    );
    tx.set(
        &store.cluster.layout.pack_counter_key(b"/"),
        &encode_i64(-1),
    );
    tx.commit().await.unwrap();

    assert!(matches!(
        store.range(pods_query(true, 0)).await,
        Err(Error::DataLoss(_))
    ));
    assert!(matches!(
        store.range(pods_query(false, 10)).await,
        Err(Error::DataLoss(_))
    ));
    let root_count = RangeQuery::Count {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/"),
            end: Bytes::from_static(b"/registry0"),
        },
        revision: 0,
    };
    assert!(matches!(
        store.range(root_count).await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_range_counter_pagination() {
    let store = new_store().await;
    let mut keys = Vec::new();
    for i in 0..12 {
        let key = format!("/registry/pods/ns/k{i:02}");
        let out = store
            .cas_txn(put_txn(key.as_bytes(), format!("v{i}").as_bytes(), 0))
            .await
            .unwrap();
        keys.push((Bytes::from(key), out.revision));
    }
    for i in 12..25 {
        let key = format!("/registry/pods/ns/k{i:02}");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), b"gone", 0))
            .await
            .unwrap()
            .revision;
        store
            .cas_txn(delete_txn(key.as_bytes(), rev))
            .await
            .unwrap();
    }

    let first = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: 0,
            limit: 5,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(first.count, 12);
    assert!(first.more);
    assert_eq!(first.kvs.len(), 5);

    store
        .cas_txn(delete_txn(&keys[8].0, keys[8].1))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(b"/registry/pods/ns/k99", b"late", 0))
        .await
        .unwrap();

    let second = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: continue_key(&first.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
            limit: 5,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(second.count, 7);
    assert!(second.more);
    assert_eq!(second.kvs.len(), 5);

    let third = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: continue_key(&second.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
            limit: 5,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(third.count, 2);
    assert!(!third.more);
    assert_eq!(third.kvs.len(), 2);

    let hist_count = store
        .range(RangeQuery::Count {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
        })
        .await
        .unwrap();
    assert_eq!(hist_count.count, 12);
    assert!(hist_count.kvs.is_empty());
    assert!(!hist_count.more);

    let non_dir_count = store
        .range(RangeQuery::Count {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/k02"),
                end: Bytes::from_static(b"/registry/pods/ns/k10"),
            },
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(non_dir_count.count, 7);
    assert!(non_dir_count.kvs.is_empty());
    assert!(!non_dir_count.more);

    let non_dir_page = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/k02"),
                end: Bytes::from_static(b"/registry/pods/ns/k10"),
            },
            revision: 0,
            limit: 3,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(non_dir_page.count, 7);
    assert!(non_dir_page.more);
    assert_eq!(non_dir_page.kvs.len(), 3);

    let full_hist = store
        .range(RangeQuery::List {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(full_hist.count, 12);
    assert_eq!(full_hist.kvs.len(), 12);
    assert!(!full_hist.more);

    let full_cur = store
        .range(RangeQuery::List {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: 0,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(full_cur.count, 12);
    assert_eq!(full_cur.kvs.len(), 12);
    assert!(!full_cur.more);
}

#[tokio::test]
async fn test_range_empty_tombstones() {
    let store = new_store().await;
    for i in 0..16 {
        let key = format!("/registry/pods/empty-ns/p{i:02}");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), b"v", 0))
            .await
            .unwrap()
            .revision;
        store
            .cas_txn(delete_txn(key.as_bytes(), rev))
            .await
            .unwrap();
    }
    let empty_span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/empty-ns/"),
        end: Bytes::from_static(b"/registry/pods/empty-ns0"),
    };
    for query in [
        RangeQuery::List {
            span: empty_span.clone(),
            revision: 0,
            keys_only: false,
        },
        RangeQuery::Page {
            span: empty_span,
            revision: 0,
            limit: 5,
            keys_only: false,
        },
    ] {
        let res = store.range(query).await.unwrap();
        assert_eq!(res.count, 0);
        assert!(res.kvs.is_empty());
        assert!(!res.more);
    }
}

#[tokio::test]
async fn test_range_final_batch_truncate() {
    let store = bootstrap_store_with_mvcc(
        fdb(),
        random_cluster(),
        MvccConfig {
            scan_batch: 16,
            scan_concurrency: 8,
            compact_batch: 64,
            ..MvccConfig::default()
        },
    )
    .await
    .unwrap();
    for i in 0..8 {
        let key = format!("/registry/pods/k{i:02}");
        store
            .cas_txn(put_txn(key.as_bytes(), b"v", 0))
            .await
            .unwrap();
    }
    let first = store.range(pods_query(false, 5)).await.unwrap();
    assert_eq!(first.count, 8);
    assert!(first.more);
    assert_eq!(first.kvs.len(), 5);

    let second = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: continue_key(&first.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: first.revision,
            limit: 5,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(second.count, 3);
    assert!(!second.more);
    assert_eq!(second.kvs.len(), 3);
}

#[tokio::test]
async fn test_range_multi_tx_handoff() {
    let cluster_id = random_cluster();
    let store = bootstrap_store_with_mvcc(
        fdb(),
        cluster_id,
        MvccConfig {
            scan_batch: 2,
            scan_concurrency: 4,
            compact_batch: 64,
            ..MvccConfig::default()
        },
    )
    .await
    .unwrap();

    let entries: Vec<(String, Vec<u8>)> = (0..40)
        .map(|i| {
            (
                format!("/registry/pods/h{i:02}"),
                format!("val-{i:02}").into_bytes(),
            )
        })
        .collect();
    let pairs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_bytes(), v.as_slice()))
        .collect();
    let write_rev = write_multi_put(&store, &pairs).await;

    let first = store.range(pods_query(false, 35)).await.unwrap();
    assert_eq!(first.count, 40);
    assert!(first.more);
    assert_eq!(first.kvs.len(), 35);
    for (kv, (k, v)) in first.kvs.iter().zip(&entries[..35]) {
        assert_eq!(kv.key.as_ref(), k.as_bytes());
        assert_eq!(kv.value.as_ref(), v.as_slice());
        assert_eq!(kv.mod_revision, write_rev);
    }

    let full = store.range(pods_query(false, 0)).await.unwrap();
    assert_eq!(full.count, 40);
    assert!(!full.more);
    assert_eq!(full.kvs.len(), 40);
    for (kv, (k, v)) in full.kvs.iter().zip(&entries) {
        assert_eq!(kv.key.as_ref(), k.as_bytes());
        assert_eq!(kv.value.as_ref(), v.as_slice());
        assert_eq!(kv.mod_revision, write_rev);
    }

    let compactor = shared_store(cluster_id).await;
    let compact_rev = compactor
        .cas_txn(put_txn(b"/registry/pods/h99", b"c", 0))
        .await
        .unwrap()
        .revision;
    compactor.compact(compact_rev).await.unwrap();

    let cache_hit_compacted = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: continue_key(&first.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: first.revision,
            limit: 10,
            keys_only: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(cache_hit_compacted, Error::Compacted));

    let cache_miss_compacted = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/h01"),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: write_rev,
            limit: 5,
            keys_only: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(cache_miss_compacted, Error::Compacted));
}

#[tokio::test]
async fn test_range_budget_timeout() {
    let store = bootstrap_store_with_mvcc(
        fdb(),
        random_cluster(),
        MvccConfig {
            scan_batch: 50,
            scan_concurrency: 1,
            compact_batch: 64,
            ..MvccConfig::default()
        },
    )
    .await
    .unwrap();
    let fast_entries: Vec<(String, Vec<u8>)> = (0..50)
        .map(|i| (format!("/registry/pods/t{i:03}"), Vec::new()))
        .collect();
    let fast_pairs: Vec<(&[u8], &[u8])> = fast_entries
        .iter()
        .map(|(k, v)| (k.as_bytes(), v.as_slice()))
        .collect();
    let r_fast = write_multi_put(&store, &fast_pairs).await;

    let slow_entries: Vec<(String, Vec<u8>)> = (50..100)
        .map(|i| (format!("/registry/pods/t{i:03}"), vec![b'x'; 8192]))
        .collect();
    let slow_pairs: Vec<(&[u8], &[u8])> = slow_entries
        .iter()
        .map(|(k, v)| (k.as_bytes(), v.as_slice()))
        .collect();
    let read_rev = write_multi_put(&store, &slow_pairs).await;
    assert!(read_rev > r_fast);
    let newer_pairs: Vec<(&[u8], &[u8])> = slow_entries
        .iter()
        .map(|(k, _)| (k.as_bytes(), b"newer".as_slice()))
        .collect();
    write_multi_put(&store, &newer_pairs).await;

    let past = tokio::time::Instant::now() - Duration::from_secs(1);
    let count_err = store
        .cluster
        .db
        .read(
            TxOp::RangeCounter,
            TxBudget::Deadline(past),
            &(),
            |_, ()| Box::pin(async { Ok(()) }),
        )
        .await
        .expect_err("expired read must timeout");
    assert!(matches!(count_err, Error::Timeout));

    let span = pods_span();
    let end_bound = span.end();
    let (begin, end) = store
        .cluster
        .layout
        .latest_range(span.start(), end_bound.as_deref());

    let fixed_snapshot = ReadSnapshot {
        read_revision: read_rev,
        header_revision: read_rev,
    };

    let tx_init = store.cluster.db.tx(TxOp::Range).unwrap();
    let init_err = store
        .collect_tx_for_test(
            &tx_init,
            CollectWindowInput {
                bounds: (&begin, &end),
                snapshot: SnapshotSource::LatestWithCounter(b"/pods/"),
                limit: Some(100),
                fetch_value: true,
                deadline: past,
                max_batches: 16,
            },
        )
        .await
        .err()
        .expect("init timeout");
    assert!(matches!(init_err, Error::Timeout));

    let tx_b0 = store.cluster.db.tx(TxOp::Range).unwrap();
    let b0_err = store
        .collect_tx_for_test(
            &tx_b0,
            CollectWindowInput {
                bounds: (&begin, &end),
                snapshot: SnapshotSource::Fixed(fixed_snapshot),
                limit: None,
                fetch_value: true,
                deadline: past,
                max_batches: 16,
            },
        )
        .await
        .err()
        .expect("batch0 timeout");
    assert!(matches!(b0_err, Error::Timeout));

    let tx_first = store.cluster.db.tx(TxOp::Range).unwrap();
    let first_part = store
        .collect_tx_for_test(
            &tx_first,
            CollectWindowInput {
                bounds: (&begin, &end),
                snapshot: SnapshotSource::Fixed(fixed_snapshot),
                limit: Some(100),
                fetch_value: true,
                deadline: tokio::time::Instant::now() + Duration::from_secs(5),
                max_batches: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(first_part.kvs.len(), 50);

    let WindowStatus::Continue(next_cursor) = first_part.status else {
        panic!("expected batch boundary handoff cursor");
    };
    let tx_rest = store.cluster.db.tx(TxOp::Range).unwrap();
    let rest = store
        .collect_tx_for_test(
            &tx_rest,
            CollectWindowInput {
                bounds: (&next_cursor, &end),
                snapshot: SnapshotSource::Fixed(first_part.snapshot),
                limit: Some(50),
                fetch_value: true,
                deadline: tokio::time::Instant::now() + Duration::from_secs(5),
                max_batches: 16,
            },
        )
        .await
        .unwrap();
    assert!(matches!(rest.status, WindowStatus::ReachedLimit(_)));
    let mut combined = first_part.kvs;
    combined.extend(rest.kvs);
    assert_eq!(combined.len(), 100);
    for (kv, (k, v)) in combined[..50].iter().zip(&fast_entries) {
        assert_eq!(kv.key.as_ref(), k.as_bytes());
        assert_eq!(kv.value.as_ref(), v.as_slice());
        assert_eq!(kv.mod_revision, r_fast);
    }
    for (kv, (k, v)) in combined[50..].iter().zip(&slow_entries) {
        assert_eq!(kv.key.as_ref(), k.as_bytes());
        assert_eq!(kv.value.as_ref(), v.as_slice());
        assert_eq!(kv.mod_revision, read_rev);
    }
}

#[tokio::test]
async fn test_range_point_matrix() {
    let cluster_id = random_cluster();
    let store = shared_store(cluster_id).await;
    let missing = b"/registry/pods/point-missing";
    let key = b"/registry/pods/point-live";
    let other = b"/registry/pods/point-other";

    let empty = store.range(point_query(missing)).await.unwrap();
    assert_eq!(empty.count, 0);
    assert!(empty.kvs.is_empty());
    assert!(!empty.more);

    let future_missing = store
        .range(point_query_at(missing, empty.revision + 10_000_000_000))
        .await
        .expect_err("future missing point query must fail");
    assert!(matches!(future_missing, Error::FutureRevision));

    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let multi_val = vec![0xAB; CHUNK_SIZE * 2 + 13];
    let r2 = store
        .cas_txn(put_txn(key, &multi_val, r1))
        .await
        .unwrap()
        .revision;
    let r3 = store.cas_txn(delete_txn(key, r2)).await.unwrap().revision;
    let r4 = store
        .cas_txn(put_txn(other, b"other-v", 0))
        .await
        .unwrap()
        .revision;

    let hist = store.range(point_query_at(key, r2)).await.unwrap();
    assert_eq!(hist.count, 1);
    assert!(!hist.more);
    assert!(hist.revision >= r4 && hist.revision > r2);
    assert_eq!(hist.kvs.len(), 1);
    assert_eq!(hist.kvs[0].key.as_ref(), key);
    assert_eq!(hist.kvs[0].value.as_ref(), multi_val.as_slice());
    assert_eq!(hist.kvs[0].create_revision, r1);
    assert_eq!(hist.kvs[0].mod_revision, r2);
    assert_eq!(hist.kvs[0].version, 2);

    let deleted_at = store.range(point_query_at(key, r3)).await.unwrap();
    assert_eq!(deleted_at.count, 0);
    assert!(deleted_at.kvs.is_empty());
    assert!(!deleted_at.more);
    assert!(deleted_at.revision >= r4);

    let future_live = store
        .range(point_query_at(other, deleted_at.revision + 10_000_000_000))
        .await
        .expect_err("future live point query must fail");
    assert!(matches!(future_live, Error::FutureRevision));

    let compacted_reader = open_mvcc_leader(
        ClusterDb::open(fdb(), cluster_id).await.unwrap(),
        Arc::clone(&store.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();
    store.compact(r2).await.unwrap();
    assert_eq!(compacted_reader.cached_compact_revision(), 0);

    let compacted_missing = compacted_reader
        .range(point_query_at(missing, r1))
        .await
        .expect_err("compacted missing point query must fail");
    assert!(matches!(compacted_missing, Error::Compacted));
    assert_eq!(compacted_reader.cached_compact_revision(), r2);

    let compacted_existing = compacted_reader
        .range(point_query_at(key, r1))
        .await
        .expect_err("compacted existing point query must fail");
    assert!(matches!(compacted_existing, Error::Compacted));

    let future_after_compact = compacted_reader
        .range(point_query_at(
            missing,
            deleted_at.revision + 10_000_000_000,
        ))
        .await
        .expect_err("future missing point query after compact must fail");
    assert!(matches!(future_after_compact, Error::FutureRevision));
}

#[tokio::test]
async fn test_counter_bounded_depth() {
    let store = new_store().await;
    let keys: &[&[u8]] = &[
        b"/registry/",
        b"/registry/direct",
        b"/registry/dir/",
        b"/registry//x",
        b"/registry/a//b",
        b"/registry/bin/\x00\xff/item",
        b"/registry/1/2/3/4/leaf",
        b"/registry/1/2/3/4/5/deep",
    ];
    let mut revs = Vec::new();
    for &key in keys {
        let rev = store
            .cas_txn(put_txn(key, b"v1", 0))
            .await
            .unwrap()
            .revision;
        revs.push(rev);
    }
    let updated = store
        .cas_txn(put_txn(b"/registry/bin/\x00\xff/item", b"v2", revs[5]))
        .await
        .unwrap();
    assert!(updated.succeeded);
    revs[5] = updated.revision;

    let prefixes: &[(&[u8], &[u8], i64)] = &[
        (b"/registry/", b"/registry0", 8),
        (b"/registry/dir/", b"/registry/dir0", 1),
        (b"/registry//", b"/registry/0", 1),
        (b"/registry/a/", b"/registry/a0", 1),
        (b"/registry/a//", b"/registry/a/0", 1),
        (b"/registry/bin/\x00\xff/", b"/registry/bin/\x00\xff0", 1),
        (b"/registry/1/2/3/4/", b"/registry/1/2/3/40", 2),
        (b"/registry/1/2/3/4/5/", b"/registry/1/2/3/4/50", 1),
    ];
    for &(start, end, expected) in prefixes {
        let count_only = store
            .range(count_prefix_query(start, end, 0))
            .await
            .unwrap();
        assert_eq!(count_only.count, expected);
        let full = store
            .range(RangeQuery::List {
                span: KeySpan::Range {
                    start: Bytes::from_static(start),
                    end: Bytes::from_static(end),
                },
                revision: 0,
                keys_only: false,
            })
            .await
            .unwrap();
        assert_eq!(full.count, expected);
        assert_eq!(full.kvs.len() as i64, expected);
    }

    store
        .cas_txn(delete_txn(b"/registry/bin/\x00\xff/item", revs[5]))
        .await
        .unwrap();
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/bin/\x00\xff/",
                b"/registry/bin/\x00\xff0",
                0,
            ))
            .await
            .unwrap()
            .count,
        0
    );
    assert_eq!(
        store
            .range(count_prefix_query(b"/registry/", b"/registry0", 0))
            .await
            .unwrap()
            .count,
        7
    );
    store
        .cas_txn(put_txn(b"/registry/bin/\x00\xff/item", b"v3", 0))
        .await
        .unwrap();
    assert_eq!(
        store
            .range(count_prefix_query(
                b"/registry/bin/\x00\xff/",
                b"/registry/bin/\x00\xff0",
                0,
            ))
            .await
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        store
            .range(count_prefix_query(b"/registry/", b"/registry0", 0))
            .await
            .unwrap()
            .count,
        8
    );
}

#[tokio::test]
async fn test_range_uncached_page_boundaries() {
    let store = bootstrap_store_with_mvcc(
        fdb(),
        random_cluster(),
        MvccConfig {
            scan_batch: 4,
            scan_concurrency: 2,
            compact_batch: 64,
            ..MvccConfig::default()
        },
    )
    .await
    .unwrap();

    let span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/1/2/3/4/5/"),
        end: Bytes::from_static(b"/registry/1/2/3/4/50"),
    };

    for i in 0..5 {
        let key = format!("/registry/1/2/3/4/5/k{i:02}");
        store
            .cas_txn(put_txn(key.as_bytes(), format!("v{i}").as_bytes(), 0))
            .await
            .unwrap();
    }

    let exact = store
        .range(RangeQuery::Page {
            span: span.clone(),
            revision: 0,
            limit: 5,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(exact.count, 5);
    assert_eq!(exact.kvs.len(), 5);
    assert!(!exact.more);

    for i in 5..9 {
        let key = format!("/registry/1/2/3/4/5/k{i:02}");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), b"tmp", 0))
            .await
            .unwrap()
            .revision;
        store
            .cas_txn(delete_txn(key.as_bytes(), rev))
            .await
            .unwrap();
    }

    let trailing_tombstones = store
        .range(RangeQuery::Page {
            span: span.clone(),
            revision: 0,
            limit: 5,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(trailing_tombstones.count, 5);
    assert_eq!(trailing_tombstones.kvs.len(), 5);
    assert!(!trailing_tombstones.more);

    let first = store
        .range(RangeQuery::Page {
            span: span.clone(),
            revision: 0,
            limit: 3,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(first.count, 5);
    assert_eq!(first.kvs.len(), 3);
    assert!(first.more);

    let second = store
        .range(RangeQuery::Page {
            span: KeySpan::Range {
                start: continue_key(&first.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/1/2/3/4/50"),
            },
            revision: first.revision,
            limit: 3,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(second.count, 2);
    assert_eq!(second.kvs.len(), 2);
    assert!(!second.more);

    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store.cluster.layout.pack_counter_key(b"/pods/"),
        &encode_i64(10),
    );
    tx.commit().await.unwrap();
    for i in 0..3 {
        let key = format!("/registry/pods/m{i:02}");
        store
            .cas_txn(put_txn(key.as_bytes(), b"v", 0))
            .await
            .unwrap();
    }
    assert!(matches!(
        store.range(pods_query(false, 5)).await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_historical_reverse_scan() {
    let store = new_store().await;
    let k = b"/registry/pods/adj";
    let k_nul = b"/registry/pods/adj\x00";
    let k_multi = b"/registry/pods/multi";
    let k_empty = b"/registry/pods/empty";

    let r0 = store
        .cas_txn(put_txn(k_nul, b"neighbor", 0))
        .await
        .unwrap()
        .revision;
    let before = store.range(point_query_at(k, r0)).await.unwrap();
    assert_eq!(before.count, 0);

    let r1 = store.cas_txn(put_txn(k, b"v1", 0)).await.unwrap().revision;
    let r2 = store.cas_txn(put_txn(k, b"v2", r1)).await.unwrap().revision;
    let _r3 = store.cas_txn(delete_txn(k, r2)).await.unwrap().revision;

    let big1 = vec![b'm'; CHUNK_SIZE * 2 + 123];
    let rm1 = store
        .cas_txn(put_txn(k_multi, &big1, 0))
        .await
        .unwrap()
        .revision;
    let rm2 = store
        .cas_txn(put_txn(k_multi, b"small-latest", rm1))
        .await
        .unwrap()
        .revision;

    let re1 = store
        .cas_txn(put_txn(k_empty, b"", 0))
        .await
        .unwrap()
        .revision;
    let _re2 = store
        .cas_txn(put_txn(k_empty, b"non-empty", re1))
        .await
        .unwrap()
        .revision;

    let p1 = store.range(point_query_at(k, r1)).await.unwrap();
    assert_eq!(p1.kvs[0].value.as_ref(), b"v1");
    let p2 = store.range(point_query_at(k, r2)).await.unwrap();
    assert_eq!(p2.kvs[0].value.as_ref(), b"v2");

    let pm1 = store.range(point_query_at(k_multi, rm1)).await.unwrap();
    assert_eq!(pm1.kvs[0].value.as_ref(), big1.as_slice());

    let span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/"),
        end: Bytes::from_static(b"/registry/pods0"),
    };
    let list_at_rm1 = store
        .range(RangeQuery::List {
            span: span.clone(),
            revision: rm1,
            keys_only: false,
        })
        .await
        .unwrap();
    let multi_row = list_at_rm1
        .kvs
        .iter()
        .find(|kv| kv.key.as_ref() == k_multi)
        .unwrap();
    assert_eq!(multi_row.value.as_ref(), big1.as_slice());

    let page_at_rm1 = store
        .range(RangeQuery::Page {
            span: span.clone(),
            revision: rm1,
            limit: 10,
            keys_only: false,
        })
        .await
        .unwrap();
    let multi_page_row = page_at_rm1
        .kvs
        .iter()
        .find(|kv| kv.key.as_ref() == k_multi)
        .unwrap();
    assert_eq!(multi_page_row.value.as_ref(), big1.as_slice());
    assert_eq!(
        store.cache.commit_hint_for_test(k_multi).map(|h| h.commit),
        Some(store.cluster.codec.versionstamp(rm2))
    );

    let keys_only_rm1 = store
        .range(RangeQuery::Page {
            span: span.clone(),
            revision: rm1,
            limit: 10,
            keys_only: true,
        })
        .await
        .unwrap();
    assert!(keys_only_rm1.kvs.iter().all(|kv| kv.value.is_empty()));

    let empty_at_re1 = store.range(point_query_at(k_empty, re1)).await.unwrap();
    assert!(empty_at_re1.kvs[0].value.is_empty());

    let cnt_rm1 = store
        .range(RangeQuery::Count {
            span: span.clone(),
            revision: rm1,
        })
        .await
        .unwrap();
    assert_eq!(cnt_rm1.count, list_at_rm1.count);

    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(&store.cluster.layout.pack_value_key(
        k_multi,
        store.cluster.codec.versionstamp(rm1),
        1,
    ));
    tx.clear(&store.cluster.layout.pack_value_key(
        k_multi,
        store.cluster.codec.versionstamp(rm1),
        2,
    ));
    tx.commit().await.unwrap();
    assert!(matches!(
        store
            .range(RangeQuery::Count {
                span: span.clone(),
                revision: rm1,
            })
            .await,
        Err(Error::DataLoss(_))
    ));

    let k_tomb = b"/registry/pods/tomb-orphan";
    let rt1 = store
        .cas_txn(put_txn(k_tomb, b"live", 0))
        .await
        .unwrap()
        .revision;
    let rt2 = store
        .cas_txn(delete_txn(k_tomb, rt1))
        .await
        .unwrap()
        .revision;
    let _rt3 = store
        .cas_txn(put_txn(k_tomb, b"reborn", 0))
        .await
        .unwrap()
        .revision;
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store
            .cluster
            .layout
            .pack_value_key(k_tomb, store.cluster.codec.versionstamp(rt2), 1),
        b"orphan",
    );
    tx.commit().await.unwrap();
    assert!(matches!(
        store.range(point_query_at(k_tomb, rt2)).await,
        Err(Error::DataLoss(_))
    ));

    let k_extra = b"/registry/pods/live-extra-chunk";
    let two_chunks = vec![b'e'; CHUNK_SIZE + 64];
    let rx1 = store
        .cas_txn(put_txn(k_extra, &two_chunks, 0))
        .await
        .unwrap()
        .revision;
    let _rx2 = store
        .cas_txn(put_txn(k_extra, b"later", rx1))
        .await
        .unwrap()
        .revision;
    let check_tx = store.cluster.db.tx(TxOp::Range).unwrap();
    let rx1_commit = store.cluster.codec.versionstamp(rx1);
    assert!(matches!(
        super::super::value::read_version_value_with_max_chunk(
            &check_tx,
            &store.cluster.layout,
            store.cluster.codec,
            &Bytes::from_static(k_extra),
            rx1_commit,
            2,
        )
        .await,
        Err(Error::DataLoss(_))
    ));
    assert!(matches!(
        super::super::value::read_version_value_with_max_chunk(
            &check_tx,
            &store.cluster.layout,
            store.cluster.codec,
            &Bytes::from_static(k_extra),
            rx1_commit,
            0,
        )
        .await,
        Err(Error::DataLoss(_))
    ));
    drop(check_tx);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store
            .cluster
            .layout
            .pack_value_key(k_extra, store.cluster.codec.versionstamp(rx1), 2),
        b"extra",
    );
    tx.commit().await.unwrap();
    assert!(matches!(
        store.range(point_query_at(k_extra, rx1)).await,
        Err(Error::DataLoss(_))
    ));
    let extra_span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/live-extra-chunk"),
        end: Bytes::from_static(b"/registry/pods/live-extra-chunk\x00"),
    };
    assert!(matches!(
        store
            .range(RangeQuery::List {
                span: extra_span.clone(),
                revision: rx1,
                keys_only: false,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
    assert!(matches!(
        store
            .range(RangeQuery::Page {
                span: extra_span,
                revision: rx1,
                limit: 10,
                keys_only: false,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_collect_batch_unselected_corrupt_record() {
    let store = new_store().await;
    let span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/1/2/3/4/5/"),
        end: Bytes::from_static(b"/registry/1/2/3/4/50"),
    };
    for i in 0..4 {
        let key = format!("/registry/1/2/3/4/5/k{i:02}");
        store
            .cas_txn(put_txn(key.as_bytes(), format!("v{i}").as_bytes(), 0))
            .await
            .unwrap();
    }
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store
            .cluster
            .layout
            .pack_latest_key(b"/registry/1/2/3/4/5/k03"),
        b"bad",
    );
    tx.commit().await.unwrap();

    let (begin, end) = store
        .cluster
        .layout
        .latest_range(span.start(), span.end().as_deref());
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    let window = store
        .collect_tx_for_test(
            &tx,
            CollectWindowInput {
                bounds: (&begin, &end),
                snapshot: SnapshotSource::Latest,
                limit: Some(2),
                fetch_value: true,
                deadline: tokio::time::Instant::now() + Duration::from_secs(2),
                max_batches: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(window.kvs.len(), 2);
    assert_eq!(window.kvs[0].key.as_ref(), b"/registry/1/2/3/4/5/k00");
    assert_eq!(window.kvs[1].key.as_ref(), b"/registry/1/2/3/4/5/k01");
}
