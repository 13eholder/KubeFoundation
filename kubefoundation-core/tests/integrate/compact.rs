use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::CompactionRequest;
use kubefoundation_proto::etcdserverpb::kv_server::Kv;
use tonic::Request;

use super::*;
use crate::backend::BackendConfig;
use crate::cluster_meta::ClusterDb;
use crate::command::{ChangePageLimit, KeySpan, RangeQuery};
use crate::config::{CompactorConfig, ElectionConfig, MvccConfig, WatchConfig};
use crate::layout::CHUNK_SIZE;
use crate::metrics::TxOp;
use crate::{Backend, Error, election};

#[tokio::test]
async fn test_physical_compact() {
    let cluster_id = random_cluster();
    let backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let kv = backend.kv_service();
    let store = Arc::clone(&backend.mvcc);

    let k_multi = b"/registry/pods/compact-multi";
    let v1 = vec![1u8; CHUNK_SIZE * 2 + 5];
    let v2 = vec![2u8; CHUNK_SIZE * 2 + 7];
    let v3 = b"v3";
    let r_m1 = store
        .cas_txn(put_txn(k_multi, &v1, 0))
        .await
        .unwrap()
        .revision;
    let r_m2 = store
        .cas_txn(put_txn(k_multi, &v2, r_m1))
        .await
        .unwrap()
        .revision;

    let k_tomb = b"/registry/pods/compact-tombstone";
    let r_t1 = store
        .cas_txn(put_txn(k_tomb, b"gone", 0))
        .await
        .unwrap()
        .revision;
    let r_t2 = store
        .cas_txn(delete_txn(k_tomb, r_t1))
        .await
        .unwrap()
        .revision;

    let k_recreated = b"/registry/pods/compact-recreated";
    let r_r1 = store
        .cas_txn(put_txn(k_recreated, b"old", 0))
        .await
        .unwrap()
        .revision;
    let r_r2 = store
        .cas_txn(delete_txn(k_recreated, r_r1))
        .await
        .unwrap()
        .revision;
    let r_r3 = store
        .cas_txn(put_txn(k_recreated, b"reborn", 0))
        .await
        .unwrap()
        .revision;

    let k_boundary = b"/registry/pods/compact-boundary";
    let r_b1 = store
        .cas_txn(put_txn(k_boundary, b"prev-boundary", 0))
        .await
        .unwrap()
        .revision;
    let k_bdel = b"/registry/pods/compact-boundary-del";
    let r_bd1 = store
        .cas_txn(put_txn(k_bdel, b"prev-del", 0))
        .await
        .unwrap()
        .revision;

    let r_b2 = store
        .cas_txn(put_txn(k_boundary, b"at-boundary", r_b1))
        .await
        .unwrap()
        .revision;
    let _r_m3 = store
        .cas_txn(put_txn(k_multi, v3, r_m2))
        .await
        .unwrap()
        .revision;

    let response = kv
        .compact(Request::new(CompactionRequest {
            revision: r_b2,
            physical: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(response.header.unwrap().revision >= r_b2);
    await_reclaimed(&store, r_b2).await;

    assert_eq!(changes_before_count(&store, r_b2).await, 0);
    assert!(!value_version_exists(&store, k_multi, r_m1).await);
    assert!(value_version_exists(&store, k_multi, r_m2).await);
    assert!(!value_version_exists(&store, k_tomb, r_t1).await);
    assert!(!value_version_exists(&store, k_tomb, r_t2).await);
    assert!(!latest_exists(&store, k_tomb).await);
    assert!(!value_version_exists(&store, k_recreated, r_r1).await);
    assert!(!value_version_exists(&store, k_recreated, r_r2).await);
    assert!(value_version_exists(&store, k_recreated, r_r3).await);
    assert!(latest_exists(&store, k_recreated).await);
    assert!(value_version_exists(&store, k_boundary, r_b1).await);
    assert!(value_version_exists(&store, k_boundary, r_b2).await);
    assert!(value_version_exists(&store, k_bdel, r_bd1).await);

    let at_boundary = store
        .range(RangeQuery::List {
            span: pods_span(),
            revision: r_b2,
            limit: 0,
            keys_only: false,
        })
        .await
        .unwrap();
    let got: Vec<_> = at_boundary
        .kvs
        .into_iter()
        .map(|item| (item.key, item.value))
        .collect();
    assert_eq!(
        got,
        vec![
            (
                Bytes::from_static(k_boundary),
                Bytes::from_static(b"at-boundary")
            ),
            (Bytes::from_static(k_bdel), Bytes::from_static(b"prev-del")),
            (Bytes::from_static(k_multi), Bytes::from(v2)),
            (
                Bytes::from_static(k_recreated),
                Bytes::from_static(b"reborn")
            ),
        ]
    );
    assert!(matches!(
        store
            .range(point_query_at(k_multi, r_b2 - 1))
            .await
            .unwrap_err(),
        Error::Compacted
    ));

    let head = store.current_revision().await.unwrap();
    let watch = store
        .change_page(
            r_b2,
            head,
            None,
            true,
            ChangePageLimit {
                page_bytes: WatchConfig::default().page_bytes,
                bucket_page: WatchConfig::default().bucket_page,
            },
        )
        .await
        .unwrap();
    assert_eq!(watch.events.len(), 2);
    assert_eq!(
        watch.events[0].prev_kv.as_ref().unwrap().value.as_ref(),
        b"prev-boundary"
    );

    let r_bd2 = store
        .cas_txn(delete_txn(k_bdel, r_bd1))
        .await
        .unwrap()
        .revision;
    kv.compact(Request::new(CompactionRequest {
        revision: r_bd2,
        physical: true,
    }))
    .await
    .unwrap();
    await_reclaimed(&store, r_bd2).await;
    assert_eq!(changes_before_count(&store, r_bd2).await, 0);
    assert!(!value_version_exists(&store, k_boundary, r_b1).await);
    assert!(value_version_exists(&store, k_boundary, r_b2).await);
    assert!(value_version_exists(&store, k_bdel, r_bd1).await);
    assert!(value_version_exists(&store, k_bdel, r_bd2).await);
    assert!(latest_exists(&store, k_bdel).await);
    let watch_del = store
        .change_page(
            r_bd2,
            store.current_revision().await.unwrap(),
            None,
            true,
            ChangePageLimit {
                page_bytes: WatchConfig::default().page_bytes,
                bucket_page: WatchConfig::default().bucket_page,
            },
        )
        .await
        .unwrap();
    assert_eq!(watch_del.events.len(), 1);
    assert_eq!(
        watch_del.events[0].prev_kv.as_ref().unwrap().value.as_ref(),
        b"prev-del"
    );

    let r_sentinel = store
        .cas_txn(put_txn(b"/registry/pods/sentinel", b"ok", 0))
        .await
        .unwrap()
        .revision;
    kv.compact(Request::new(CompactionRequest {
        revision: r_sentinel,
        physical: true,
    }))
    .await
    .unwrap();
    await_reclaimed(&store, r_sentinel).await;
    assert_eq!(changes_before_count(&store, r_sentinel).await, 0);
    assert!(!value_version_exists(&store, k_bdel, r_bd1).await);
    assert!(!value_version_exists(&store, k_bdel, r_bd2).await);
    assert!(!latest_exists(&store, k_bdel).await);
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_physical_compact_batch() {
    let cluster_id = random_cluster();
    let backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let kv = backend.kv_service();
    let store = Arc::clone(&backend.mvcc);
    let key = b"/registry/pods/batch-churn";
    let mut revs = Vec::new();
    let mut prev = 0;
    for i in 0..80u8 {
        prev = store
            .cas_txn(put_txn(key, &[i; 16], prev))
            .await
            .unwrap()
            .revision;
        revs.push(prev);
    }
    let deleted = store.cas_txn(delete_txn(key, prev)).await.unwrap().revision;
    let sentinel = store
        .cas_txn(put_txn(b"/registry/pods/batch-sentinel", b"s", 0))
        .await
        .unwrap()
        .revision;
    kv.compact(Request::new(CompactionRequest {
        revision: sentinel,
        physical: true,
    }))
    .await
    .unwrap();
    await_reclaimed(&store, sentinel).await;
    assert_eq!(changes_before_count(&store, sentinel).await, 0);
    assert!(!latest_exists(&store, key).await);
    for rev in revs {
        assert!(!value_version_exists(&store, key, rev).await);
    }
    assert!(!value_version_exists(&store, key, deleted).await);
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 1);
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_compact_timer() {
    let cluster_id = random_cluster();
    let cluster = ClusterDb::open(fdb(), cluster_id).await.unwrap();
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let election = ElectionConfig::default();
    let leadership =
        election::campaign_until_leader(&cluster.db, &cluster.layout, election, stop_rx)
            .await
            .unwrap()
            .unwrap();
    let backend = Backend::open_leader(
        cluster,
        cluster_id,
        leadership,
        BackendConfig {
            election,
            compactor: CompactorConfig {
                interval_ms: 50,
                ..CompactorConfig::default()
            },
            ..BackendConfig::default()
        },
    )
    .await
    .unwrap();
    let kv = backend.kv_service();
    let store = Arc::clone(&backend.mvcc);
    let key = b"/registry/pods/timer-compact";
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let sentinel = store
        .cas_txn(put_txn(b"/registry/pods/timer-sentinel", b"ok", 0))
        .await
        .unwrap()
        .revision;
    kv.compact(Request::new(CompactionRequest {
        revision: sentinel,
        physical: false,
    }))
    .await
    .unwrap();
    await_reclaimed(&store, sentinel).await;
    assert!(!value_version_exists(&store, key, r1).await);
    assert!(value_version_exists(&store, key, r2).await);
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_physical_compact_mid_range() {
    let cluster_id = random_cluster();
    let backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let kv = backend.kv_service();
    let store = Arc::clone(&backend.mvcc);
    let mut r1 = 0;
    for i in 0..4 {
        let key = format!("/registry/pods/mid-{i:02}");
        r1 = store
            .cas_txn(put_txn(key.as_bytes(), b"v1", 0))
            .await
            .unwrap()
            .revision;
    }
    let (begin, end) = store
        .cluster
        .layout
        .latest_range(b"/registry/pods/", Some(b"/registry/pods0"));
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let span = pods_span();
    let page = store
        .read_tx_for_test(
            &tx,
            AttemptInput {
                span: &span,
                revision: 0,
                limit: 2,
                keys_only: false,
                bounds: (begin.as_slice(), end.as_slice()),
                snapshot_on_entry: None,
                known_total_on_entry: None,
                counter_target: None,
                outer_kvs_len: 0,
                deadline: tokio::time::Instant::now() + Duration::from_secs(2),
                max_batches: 1,
            },
        )
        .await
        .unwrap();
    let mut r2 = store
        .cas_txn(put_txn(b"/registry/pods/mid-00", b"v2", r1))
        .await
        .unwrap()
        .revision;
    while r2 <= page.snapshot.read_revision {
        tokio::time::sleep(Duration::from_millis(2)).await;
        r2 = store
            .cas_txn(put_txn(b"/registry/pods/mid-00", b"v3", r2))
            .await
            .unwrap()
            .revision;
    }
    kv.compact(Request::new(CompactionRequest {
        revision: r2,
        physical: true,
    }))
    .await
    .unwrap();
    await_reclaimed(&store, r2).await;
    let tx2 = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let err = store
        .read_tx_for_test(
            &tx2,
            AttemptInput {
                span: &span,
                revision: 0,
                limit: 2,
                keys_only: false,
                bounds: (begin.as_slice(), end.as_slice()),
                snapshot_on_entry: Some(page.snapshot),
                known_total_on_entry: None,
                counter_target: None,
                outer_kvs_len: 0,
                deadline: tokio::time::Instant::now() + Duration::from_secs(2),
                max_batches: 1,
            },
        )
        .await
        .err()
        .expect("compacted mid-scan page must fail");
    assert!(matches!(err, Error::Compacted));
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_background_compactor() {
    let cluster_id = random_cluster();
    let store = shared_store(cluster_id).await;
    let k1 = b"/registry/pods/bg-k1";
    let k2 = b"/registry/pods/bg-k2";
    let r1 = store.cas_txn(put_txn(k1, b"v1", 0)).await.unwrap().revision;
    let r2 = store
        .cas_txn(put_txn(k1, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let r_del = store
        .cas_txn(put_txn(k2, b"bye", 0))
        .await
        .unwrap()
        .revision;
    store.cas_txn(delete_txn(k2, r_del)).await.unwrap();
    let r_head1 = store
        .cas_txn(put_txn(b"/registry/pods/bg-head1", b"h1", 0))
        .await
        .unwrap()
        .revision;
    store.compact(r_head1).await.unwrap();
    assert!(latest_exists(&store, k2).await);
    assert!(value_version_exists(&store, k1, r1).await);

    step_down_store(&store).await.unwrap();
    let backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let store = Arc::clone(&backend.mvcc);
    tokio::time::timeout(Duration::from_secs(10), async {
        while changes_before_count(&store, r_head1).await > 0
            || latest_exists(&store, k2).await
            || value_version_exists(&store, k1, r1).await
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(value_version_exists(&store, k1, r2).await);

    let k3 = b"/registry/pods/bg-k3";
    let r3 = store
        .cas_txn(put_txn(k1, b"v3", r2))
        .await
        .unwrap()
        .revision;
    let r_k3 = store
        .cas_txn(put_txn(k3, b"tmp", 0))
        .await
        .unwrap()
        .revision;
    store.cas_txn(delete_txn(k3, r_k3)).await.unwrap();
    let r_head2 = store
        .cas_txn(put_txn(b"/registry/pods/bg-head2", b"h2", 0))
        .await
        .unwrap()
        .revision;
    backend
        .kv_service()
        .compact(Request::new(CompactionRequest {
            revision: r_head2,
            physical: false,
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(changes_before_count(&store, r_head2).await > 0);
    assert!(latest_exists(&store, k3).await);
    assert!(value_version_exists(&store, k1, r2).await);

    let r_head3 = store
        .cas_txn(put_txn(b"/registry/pods/bg-head3", b"h3", 0))
        .await
        .unwrap()
        .revision;
    backend
        .kv_service()
        .compact(Request::new(CompactionRequest {
            revision: r_head3,
            physical: true,
        }))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while changes_before_count(&store, r_head3).await > 0
            || latest_exists(&store, k3).await
            || value_version_exists(&store, k1, r2).await
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(value_version_exists(&store, k1, r3).await);
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_change_page_revision_alignment() {
    let store = new_store().await;
    let same_bucket = keys_in_bucket("/registry/pods/align-", 0, 7);
    let other_bucket = keys_in_bucket("/registry/pods/other-", 1, 1);

    let r1 = store
        .cas_txn(put_txn(&same_bucket[0], b"early-1", 0))
        .await
        .unwrap()
        .revision;
    let r_multi = write_multi_put(
        &store,
        &[
            (&same_bucket[1], b"m1"),
            (&same_bucket[2], b"m2"),
            (&same_bucket[3], b"m3"),
            (&same_bucket[4], b"m4"),
            (&other_bucket[0], b"m5"),
        ],
    )
    .await;
    let r_late = store
        .cas_txn(put_txn(&same_bucket[5], b"late-1", 0))
        .await
        .unwrap()
        .revision;

    let head = store.current_revision().await.unwrap();
    let mut seen = Vec::new();
    let mut next = r1;
    while next <= head {
        let page = store
            .change_page(
                next,
                head,
                None,
                true,
                ChangePageLimit {
                    page_bytes: usize::MAX,
                    bucket_page: 2,
                },
            )
            .await
            .unwrap();
        let multi_on_page = page
            .events
            .iter()
            .filter(|e| e.kv.mod_revision == r_multi)
            .count();
        assert!(multi_on_page == 0 || multi_on_page == 5);
        seen.extend(page.events);
        next = page.revision + 1;
    }
    assert_eq!(seen.len(), 7);
    assert_eq!(seen[0].kv.mod_revision, r1);
    let multi_keys: Vec<&[u8]> = seen[1..6].iter().map(|e| e.kv.key.as_ref()).collect();
    assert_eq!(
        multi_keys,
        vec![
            same_bucket[1].as_slice(),
            same_bucket[2].as_slice(),
            same_bucket[3].as_slice(),
            same_bucket[4].as_slice(),
            other_bucket[0].as_slice(),
        ]
    );
    assert_eq!(seen[6].kv.mod_revision, r_late);

    let capped = store
        .change_page(
            r_multi,
            head,
            None,
            true,
            ChangePageLimit {
                page_bytes: 1,
                bucket_page: 64,
            },
        )
        .await
        .unwrap();
    assert_eq!(capped.revision, r_multi);
    assert_eq!(capped.events.len(), 5);
    assert!(capped.events.iter().all(|e| e.kv.mod_revision == r_multi));

    let rest = store
        .change_page(
            capped.revision + 1,
            head,
            None,
            true,
            ChangePageLimit {
                page_bytes: 1,
                bucket_page: 64,
            },
        )
        .await
        .unwrap();
    assert_eq!(rest.events.len(), 1);
    assert_eq!(rest.events[0].kv.mod_revision, r_late);

    let wide_keys: Vec<Vec<u8>> = (0..35)
        .map(|i| format!("/registry/pods/wide-{i:03}").into_bytes())
        .collect();
    let wide_entries: Vec<(&[u8], &[u8])> = wide_keys
        .iter()
        .map(|k| (k.as_slice(), b"wide-val".as_slice()))
        .collect();
    let r_wide = write_multi_put(&store, &wide_entries).await;
    let r_after_wide = store
        .cas_txn(put_txn(b"/registry/pods/after-wide", b"tail", 0))
        .await
        .unwrap()
        .revision;
    let wide_head = store.current_revision().await.unwrap();
    let wide_capped = store
        .change_page(
            r_wide,
            wide_head,
            None,
            true,
            ChangePageLimit {
                page_bytes: 1,
                bucket_page: 64,
            },
        )
        .await
        .unwrap();
    assert_eq!(wide_capped.revision, r_wide);
    assert_eq!(wide_capped.events.len(), 35);
    let actual_wide_keys: Vec<&[u8]> = wide_capped
        .events
        .iter()
        .map(|e| e.kv.key.as_ref())
        .collect();
    let expected_wide_keys: Vec<&[u8]> = wide_keys.iter().map(Vec::as_slice).collect();
    assert_eq!(actual_wide_keys, expected_wide_keys);

    let wide_next = store
        .change_page(
            wide_capped.revision + 1,
            wide_head,
            None,
            true,
            ChangePageLimit {
                page_bytes: 1,
                bucket_page: 64,
            },
        )
        .await
        .unwrap();
    assert_eq!(wide_next.events.len(), 1);
    assert_eq!(wide_next.events[0].kv.mod_revision, r_after_wide);
    assert_eq!(
        wide_next.events[0].kv.key.as_ref(),
        b"/registry/pods/after-wide"
    );
}

#[tokio::test]
async fn test_reclaim_step_mid_commit() {
    let cluster_id = random_cluster();
    let cfg = MvccConfig {
        compact_batch: 2,
        ..MvccConfig::default()
    };
    let cluster = ClusterDb::open(fdb(), cluster_id).await.unwrap();
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let leadership = election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        ElectionConfig::default(),
        stop_rx,
    )
    .await
    .unwrap()
    .unwrap();
    let store = open_mvcc_leader(cluster, leadership.fence, cfg)
        .await
        .unwrap();

    let keys = keys_in_bucket("/registry/pods/reclaim-same-", 0, 5);
    let entries: Vec<(&[u8], &[u8])> = keys
        .iter()
        .map(|k| (k.as_slice(), b"v1".as_slice()))
        .collect();
    let r1 = write_multi_put(&store, &entries).await;
    let r2 = store
        .cas_txn(put_txn(&keys[0], b"v2", r1))
        .await
        .unwrap()
        .revision;
    let compact_rev = r2 + 1;
    store.compact(compact_rev).await.unwrap();

    let mut cursor = None;
    let mut steps = 0usize;
    while let Some(next) = store
        .reclaim_step(0, cursor.as_deref(), compact_rev)
        .await
        .unwrap()
    {
        steps += 1;
        cursor = Some(next);
    }
    assert!(steps >= 3);
    assert_eq!(changes_before_count(&store, compact_rev).await, 0);
    assert!(!value_version_exists(&store, &keys[0], r1).await);
    assert!(value_version_exists(&store, &keys[0], r2).await);
    assert_eq!(
        store.range(point_query(&keys[1])).await.unwrap().kvs[0]
            .value
            .as_ref(),
        b"v1"
    );
}

#[tokio::test]
async fn test_change_page_soft_budget() {
    let store = new_store().await;

    let large_keys: Vec<Vec<u8>> = (0..40)
        .map(|i| format!("/registry/pods/soft-large-{i:03}").into_bytes())
        .collect();
    let large_entries: Vec<(&[u8], &[u8])> = large_keys
        .iter()
        .map(|k| (k.as_slice(), b"large-group-val".as_slice()))
        .collect();
    let r_large = write_multi_put(&store, &large_entries).await;
    let r_after = store
        .cas_txn(put_txn(b"/registry/pods/soft-after", b"after", 0))
        .await
        .unwrap()
        .revision;
    let head1 = store.current_revision().await.unwrap();

    let page1 = store
        .change_page_with_budget_for_test(
            (r_large, head1),
            None,
            true,
            ChangePageLimit {
                page_bytes: usize::MAX,
                bucket_page: 64,
            },
            (1, Duration::ZERO),
        )
        .await
        .unwrap();
    assert_eq!(page1.revision, r_large);
    assert_eq!(page1.events.len(), 40);
    assert!(page1.events.iter().all(|e| e.kv.mod_revision == r_large));
    let got_large_keys: Vec<&[u8]> = page1.events.iter().map(|e| e.kv.key.as_ref()).collect();
    let expected_large_keys: Vec<&[u8]> = large_keys.iter().map(Vec::as_slice).collect();
    assert_eq!(got_large_keys, expected_large_keys);

    let page2 = store
        .change_page_with_budget_for_test(
            (page1.revision + 1, head1),
            None,
            true,
            ChangePageLimit {
                page_bytes: usize::MAX,
                bucket_page: 64,
            },
            (1, Duration::ZERO),
        )
        .await
        .unwrap();
    assert_eq!(page2.revision, head1);
    assert_eq!(page2.events.len(), 1);
    assert_eq!(page2.events[0].kv.mod_revision, r_after);
    assert_eq!(
        page2.events[0].kv.key.as_ref(),
        b"/registry/pods/soft-after"
    );

    let b0_keys = keys_in_bucket("/registry/pods/tail-b0-", 0, 10);
    let b1_keys = keys_in_bucket("/registry/pods/tail-b1-", 1, 1);
    let mut tail_entries: Vec<(&[u8], &[u8])> = b0_keys[..9]
        .iter()
        .map(|k| (k.as_slice(), b"tail-b0".as_slice()))
        .collect();
    tail_entries.push((b1_keys[0].as_slice(), b"tail-b1"));
    let r_tail = write_multi_put(&store, &tail_entries).await;
    let r_tail_next = store
        .cas_txn(put_txn(&b0_keys[9], b"tail-next", 0))
        .await
        .unwrap()
        .revision;
    let head2 = store.current_revision().await.unwrap();

    let mut seen = Vec::new();
    let mut next = r_tail;
    let mut first_page_checked = false;
    while next <= head2 {
        let page = store
            .change_page_with_budget_for_test(
                (next, head2),
                None,
                true,
                ChangePageLimit {
                    page_bytes: usize::MAX,
                    bucket_page: 2,
                },
                (16, Duration::ZERO),
            )
            .await
            .unwrap();
        if !first_page_checked {
            assert_eq!(page.revision, r_tail);
            assert_eq!(page.events.len(), 10);
            assert!(page.events.iter().all(|e| e.kv.mod_revision == r_tail));
            first_page_checked = true;
        }
        assert!(page.revision >= next);
        seen.extend(page.events);
        next = page.revision + 1;
    }
    assert_eq!(seen.len(), 11);
    let expected_tail_keys: Vec<&[u8]> = tail_entries
        .iter()
        .map(|(k, _)| *k)
        .chain(std::iter::once(b0_keys[9].as_slice()))
        .collect();
    let got_tail_keys: Vec<&[u8]> = seen.iter().map(|e| e.kv.key.as_ref()).collect();
    assert_eq!(got_tail_keys, expected_tail_keys);
    assert_eq!(seen[10].kv.mod_revision, r_tail_next);

    let bytes_samples = Arc::new(Mutex::new(Vec::new()));
    let recorder = TxBytesReadRecorder(Arc::clone(&bytes_samples));
    let _rec_guard = metrics::set_default_local_recorder(&recorder);

    let miss_keys = keys_in_bucket(&format!("/registry/pods/miss-{}/", "x".repeat(180)), 0, 65);
    let r_miss_start = store
        .cas_txn(put_txn(&miss_keys[0], b"miss", 0))
        .await
        .unwrap()
        .revision;
    let r_miss_tail_entries: Vec<(&[u8], &[u8])> = miss_keys[1..]
        .iter()
        .map(|k| (k.as_slice(), b"m".as_slice()))
        .collect();
    let r_miss_tail = write_multi_put(&store, &r_miss_tail_entries).await;
    let r_match = store
        .cas_txn(put_txn(b"/registry/pods/match-target", b"hit", 0))
        .await
        .unwrap()
        .revision;
    let filter = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/match-"),
        end: Bytes::from_static(b"/registry/pods/match."),
    };
    let round0_only = store
        .change_page_with_budget_for_test(
            (r_miss_start, r_match),
            Some(&filter),
            false,
            ChangePageLimit {
                page_bytes: usize::MAX,
                bucket_page: 1,
            },
            (16, Duration::ZERO),
        )
        .await
        .unwrap();
    assert!(round0_only.events.is_empty());
    assert_eq!(round0_only.revision, r_miss_start);

    let mut r0_page = None;
    let mut r0_read_bytes = None;
    for _ in 0..4 {
        bytes_samples.lock().unwrap().clear();
        let page = store
            .change_page_with_budget_for_test(
                (r_miss_start, r_match),
                Some(&filter),
                false,
                ChangePageLimit {
                    page_bytes: usize::MAX,
                    bucket_page: 1,
                },
                (1, Duration::from_secs(5)),
            )
            .await
            .unwrap();
        if let Some(bytes) = watch_recover_single_attempt_bytes(&bytes_samples) {
            r0_page = Some(page);
            r0_read_bytes = Some(bytes);
            break;
        }
    }
    let r0_page = r0_page.expect("single-attempt round0 baseline");
    let r0_read_bytes = r0_read_bytes.expect("single-attempt round0 bytes");
    assert_eq!(r0_page.revision, r_miss_start);

    let mut hit_mid_scan = false;
    for _ in 0..4 {
        let t_full = tokio::time::Instant::now();
        let full_scan = store
            .change_page_with_budget_for_test(
                (r_miss_start, r_match),
                Some(&filter),
                false,
                ChangePageLimit {
                    page_bytes: usize::MAX,
                    bucket_page: 1,
                },
                (16, Duration::from_secs(5)),
            )
            .await
            .unwrap();
        let scan_full_dur = t_full.elapsed();
        assert!(full_scan.revision >= r_miss_tail);

        let mut scan_lo = Duration::ZERO;
        let mut scan_hi = scan_full_dur
            .saturating_mul(2)
            .max(Duration::from_millis(1));
        for _ in 0..14 {
            let mid = scan_lo + (scan_hi.saturating_sub(scan_lo)) / 2;
            bytes_samples.lock().unwrap().clear();
            let page = store
                .change_page_with_budget_for_test(
                    (r_miss_start, r_match),
                    Some(&filter),
                    false,
                    ChangePageLimit {
                        page_bytes: usize::MAX,
                        bucket_page: 1,
                    },
                    (16, mid),
                )
                .await
                .unwrap();
            let read_bytes = watch_recover_single_attempt_bytes(&bytes_samples);
            assert!(page.revision >= r0_page.revision);
            if page.revision == r0_page.revision {
                assert!(page.events.is_empty());
                if read_bytes.is_some_and(|b| b > r0_read_bytes + 4096) {
                    hit_mid_scan = true;
                    break;
                }
                scan_lo = mid;
            } else {
                scan_hi = mid;
            }
        }
        if hit_mid_scan {
            break;
        }
    }
    assert!(hit_mid_scan);

    let mut matched = Vec::new();
    let mut cursor = r0_page.revision + 1;
    while cursor <= r_match {
        let page = store
            .change_page_with_budget_for_test(
                (cursor, r_match),
                Some(&filter),
                false,
                ChangePageLimit {
                    page_bytes: usize::MAX,
                    bucket_page: 2,
                },
                (16, Duration::ZERO),
            )
            .await
            .unwrap();
        assert!(page.revision >= cursor);
        matched.extend(page.events);
        cursor = page.revision + 1;
    }
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].kv.mod_revision, r_match);
    assert_eq!(matched[0].kv.key.as_ref(), b"/registry/pods/match-target");

    let r_mf_0 = store
        .cas_txn(put_txn(b"/registry/pods/mf-0", b"tiny", 0))
        .await
        .unwrap()
        .revision;
    let mf_val = vec![0x5Au8; CHUNK_SIZE * 4];
    let mf_keys: Vec<Vec<u8>> = (0..160)
        .map(|i| format!("/registry/pods/mf-big-{i:03}").into_bytes())
        .collect();
    let mf_entries: Vec<(&[u8], &[u8])> = mf_keys
        .iter()
        .map(|k| (k.as_slice(), mf_val.as_slice()))
        .collect();
    let r_mf_big = write_multi_put(&store, &mf_entries).await;
    let r_mf_tail = store
        .cas_txn(put_txn(b"/registry/pods/mf-tail", b"end", 0))
        .await
        .unwrap()
        .revision;

    let mut hit_mid_hydrate = false;
    for _ in 0..4 {
        let th1 = tokio::time::Instant::now();
        let _ = store
            .change_page_with_budget_for_test(
                (r_mf_0, r_mf_tail),
                None,
                false,
                ChangePageLimit {
                    page_bytes: usize::MAX,
                    bucket_page: 256,
                },
                (1, Duration::from_secs(5)),
            )
            .await
            .unwrap();
        let t_hyd_all = th1.elapsed();

        let mut hyd_lo = Duration::ZERO;
        let mut hyd_hi = t_hyd_all.saturating_mul(2).max(Duration::from_millis(1));
        for _ in 0..14 {
            let mid = hyd_lo + (hyd_hi.saturating_sub(hyd_lo)) / 2;
            bytes_samples.lock().unwrap().clear();
            let page = store
                .change_page_with_budget_for_test(
                    (r_mf_0, r_mf_tail),
                    None,
                    false,
                    ChangePageLimit {
                        page_bytes: usize::MAX,
                        bucket_page: 256,
                    },
                    (1, mid),
                )
                .await
                .unwrap();
            let read_bytes = watch_recover_single_attempt_bytes(&bytes_samples);
            if page.revision == r_mf_0 {
                assert_eq!(page.events.len(), 1);
                assert_eq!(page.events[0].kv.mod_revision, r_mf_0);
                if read_bytes.is_some_and(|b| b > (20 * mf_val.len()) as u64) {
                    hit_mid_hydrate = true;
                    break;
                }
                hyd_lo = mid;
            } else {
                hyd_hi = mid;
            }
        }
        if hit_mid_hydrate {
            break;
        }
    }
    assert!(hit_mid_hydrate);

    let big_page = store
        .change_page_with_budget_for_test(
            (r_mf_0 + 1, r_mf_tail),
            None,
            false,
            ChangePageLimit {
                page_bytes: usize::MAX,
                bucket_page: 256,
            },
            (1, Duration::ZERO),
        )
        .await
        .unwrap();
    assert_eq!(big_page.revision, r_mf_big);
    assert_eq!(big_page.events.len(), 160);
    assert!(
        big_page
            .events
            .iter()
            .all(|e| e.kv.mod_revision == r_mf_big)
    );
    let got_mf_keys: Vec<&[u8]> = big_page.events.iter().map(|e| e.kv.key.as_ref()).collect();
    let expected_mf_keys: Vec<&[u8]> = mf_keys.iter().map(Vec::as_slice).collect();
    assert_eq!(got_mf_keys, expected_mf_keys);

    let tail_page = store
        .change_page_with_budget_for_test(
            (big_page.revision + 1, r_mf_tail),
            None,
            false,
            ChangePageLimit {
                page_bytes: usize::MAX,
                bucket_page: 256,
            },
            (1, Duration::ZERO),
        )
        .await
        .unwrap();
    assert_eq!(tail_page.revision, r_mf_tail);
    assert_eq!(tail_page.events.len(), 1);
    assert_eq!(tail_page.events[0].kv.mod_revision, r_mf_tail);
}

#[tokio::test]
async fn test_change_page_multi_window() {
    let store = new_store().await;

    let mut single_expected = Vec::with_capacity(45);
    for i in 0..45 {
        let key = format!("/registry/pods/mw-single-{i:03}").into_bytes();
        let rev = store
            .cas_txn(put_txn(&key, b"s", 0))
            .await
            .unwrap()
            .revision;
        single_expected.push((rev, key));
    }
    let r_single_start = single_expected[0].0;
    let head1 = store.current_revision().await.unwrap();

    let single_page = store
        .change_page(
            r_single_start,
            head1,
            None,
            false,
            ChangePageLimit {
                page_bytes: 1024 * 1024,
                bucket_page: 256,
            },
        )
        .await
        .unwrap();
    assert_eq!(single_page.revision, head1);
    assert_eq!(single_page.events.len(), 45);
    for (ev, (rev, key)) in single_page.events.iter().zip(&single_expected) {
        assert_eq!(ev.kv.mod_revision, *rev);
        assert_eq!(ev.kv.key.as_ref(), key.as_slice());
    }

    let payload = vec![b'p'; CHUNK_SIZE];
    let mut pair_expected = Vec::with_capacity(120);
    let mut r_pair_start = 0;
    for i in 0..60 {
        let k1 = format!("/registry/pods/mw-pair-{i:03}-a").into_bytes();
        let k2 = format!("/registry/pods/mw-pair-{i:03}-b").into_bytes();
        let rev = write_multi_put(&store, &[(&k1, &payload), (&k2, &payload)]).await;
        if i == 0 {
            r_pair_start = rev;
        }
        pair_expected.push((rev, k1));
        pair_expected.push((rev, k2));
    }
    let head2 = store.current_revision().await.unwrap();
    let exact_event_bytes = crate::command::event_bytes(&crate::command::Event {
        kind: crate::command::EventType::Put,
        kv: crate::command::KeyValue {
            key: Bytes::copy_from_slice(&pair_expected[0].1),
            value: Bytes::from(payload),
            create_revision: 0,
            mod_revision: 0,
            version: 1,
            lease: 0,
        },
        prev_kv: None,
    });
    let cap_bytes = exact_event_bytes * 35;

    let bytes_samples = Arc::new(Mutex::new(Vec::new()));
    let recorder = TxBytesReadRecorder(Arc::clone(&bytes_samples));
    let _rec_guard = metrics::set_default_local_recorder(&recorder);

    let mut first_pair_page = None;
    let mut first_read_bytes = None;
    for _ in 0..4 {
        bytes_samples.lock().unwrap().clear();
        let page = store
            .change_page(
                r_pair_start,
                head2,
                None,
                false,
                ChangePageLimit {
                    page_bytes: cap_bytes,
                    bucket_page: 256,
                },
            )
            .await
            .unwrap();
        if let Some(bytes) = watch_recover_single_attempt_bytes(&bytes_samples) {
            first_pair_page = Some(page);
            first_read_bytes = Some(bytes);
            break;
        }
    }
    let first_pair_page = first_pair_page.expect("single-attempt page budget read");
    let first_read_bytes = first_read_bytes.expect("single-attempt page budget bytes");
    assert_eq!(first_pair_page.events.len(), 36);
    assert!(first_read_bytes >= (64 * CHUNK_SIZE) as u64);
    assert!(first_read_bytes < (76 * CHUNK_SIZE) as u64);
    assert_eq!(first_pair_page.events.len() % 2, 0);
    assert_eq!(
        first_pair_page.revision,
        first_pair_page.events.last().unwrap().kv.mod_revision
    );
    assert!(first_pair_page.revision < head2);

    let mut all_pair_events = first_pair_page.events;
    let mut cursor = first_pair_page.revision + 1;
    while cursor <= head2 {
        let page = store
            .change_page(
                cursor,
                head2,
                None,
                false,
                ChangePageLimit {
                    page_bytes: cap_bytes,
                    bucket_page: 256,
                },
            )
            .await
            .unwrap();
        assert_eq!(page.events.len() % 2, 0);
        for chunk in page.events.chunks_exact(2) {
            assert_eq!(chunk[0].kv.mod_revision, chunk[1].kv.mod_revision);
        }
        all_pair_events.extend(page.events);
        cursor = page.revision + 1;
    }
    assert_eq!(all_pair_events.len(), 120);
    for (ev, (rev, key)) in all_pair_events.iter().zip(&pair_expected) {
        assert_eq!(ev.kv.mod_revision, *rev);
        assert_eq!(ev.kv.key.as_ref(), key.as_slice());
    }
}
