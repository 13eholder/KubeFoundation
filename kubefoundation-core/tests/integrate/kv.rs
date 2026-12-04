use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::join;

use super::*;
use crate::cluster_meta::{self, ClusterDb};
use crate::command::{ChangePageLimit, RangeQuery};
use crate::config::{ElectionConfig, MvccConfig, WatchConfig};
use crate::fdb::{RangeOption, StreamingMode};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LATEST_RECORD_LEN, Layout, Meta, OP_DELETE, OP_PUT, VALUE_HEADER_LEN,
};
use crate::metrics::TxOp;
use crate::rev::CommitVersion;
use crate::{Error, election};

#[tokio::test]
async fn test_kv_crud() {
    let store = new_store().await;
    let key = b"/registry/pods/web-0";

    let out = store.cas_txn(put_txn(key, b"v1", 0)).await.unwrap();
    assert!(out.succeeded);
    let rev1 = out.revision;
    assert!(rev1 > 0);

    let got = store.range(point_query(key)).await.unwrap();
    assert_eq!(got.count, 1);
    let kv = &got.kvs[0];
    assert_eq!(kv.value, Bytes::from_static(b"v1"));
    assert_eq!(kv.mod_revision, rev1);
    assert_eq!(kv.create_revision, rev1);
    assert_eq!(kv.version, 1);

    let out = store
        .cas_txn(put_txn(key, b"v2-longer-value", rev1))
        .await
        .unwrap();
    assert!(out.succeeded);
    let rev2 = out.revision;
    assert!(rev2 > rev1);

    let got = store.range(point_query(key)).await.unwrap();
    let kv = &got.kvs[0];
    assert_eq!(kv.value, Bytes::from_static(b"v2-longer-value"));
    assert_eq!(kv.mod_revision, rev2);
    assert_eq!(kv.create_revision, rev1);
    assert_eq!(kv.version, 2);

    let out = store.cas_txn(delete_txn(key, rev2)).await.unwrap();
    assert!(out.succeeded);
    assert_eq!(out.deleted, 1);
    assert!(out.revision > rev2);

    let got = store.range(point_query(key)).await.unwrap();
    assert_eq!(got.count, 0);

    let out = store.cas_txn(delete_txn(key, 0)).await.unwrap();
    assert!(out.succeeded);
    assert_eq!(out.deleted, 0);

    let tx = store.cluster.db.tx(TxOp::TxnCas).expect("transaction");
    let rows = tx
        .get_range(
            &RangeOption {
                mode: StreamingMode::WantAll,
                ..RangeOption::from(store.cluster.layout.change_range())
            },
            1,
            true,
        )
        .await
        .expect("change rows");
    assert!(!rows.more());
    let changes: Vec<ChangeRecord> = rows
        .iter()
        .map(|row| {
            bincode::serde::decode_from_slice(
                row.value(),
                bincode::config::standard().with_fixed_int_encoding(),
            )
            .unwrap()
            .0
        })
        .collect();
    let expected = [
        (OP_PUT, CommitVersion::ZERO),
        (OP_PUT, store.cluster.codec.versionstamp(rev1)),
        (OP_DELETE, store.cluster.codec.versionstamp(rev2)),
    ]
    .map(|(op, prev_commit)| ChangeRecord {
        op,
        prev_tombstone: false,
        prev_commit,
        key: Bytes::from_static(key),
    });
    assert_eq!(changes, expected);
}

#[tokio::test]
async fn test_stale_mod_compare() {
    let store = new_store().await;
    let key = b"/registry/pods/stale";
    store.cas_txn(put_txn(key, b"current", 0)).await.unwrap();

    let mut txn = put_txn(key, b"new", 0);
    txn.get_on_failure = true;
    let out = store.cas_txn(txn).await.unwrap();
    assert!(!out.succeeded);
    assert_eq!(out.deleted, 0);
    let kv = out.kv.expect("else kv");
    assert_eq!(kv.value, Bytes::from_static(b"current"));
    assert_eq!(kv.version, 1);
    assert!(kv.mod_revision <= out.revision);

    let got = store.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::from_static(b"current"));
}

#[tokio::test]
async fn test_version_compare() {
    let store = new_store().await;
    let key = b"/registry/pods/versioned";
    store.cas_txn(put_txn(key, b"a", 0)).await.unwrap();

    let out = store.cas_txn(version_txn(key, b"b", 1)).await.unwrap();
    assert!(out.succeeded);

    let out = store.cas_txn(version_txn(key, b"c", 1)).await.unwrap();
    assert!(!out.succeeded);
    assert_eq!(out.kv.unwrap().value, Bytes::from_static(b"b"));

    let got = store.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::from_static(b"b"));
    assert_eq!(got.kvs[0].version, 2);
}

#[tokio::test]
async fn test_tombstone_recreate() {
    let store = new_store().await;
    let key = b"/registry/pods/phoenix";
    let r1 = store
        .cas_txn(put_txn(key, b"one", 0))
        .await
        .unwrap()
        .revision;
    let deleted = store.cas_txn(delete_txn(key, r1)).await.unwrap();
    let out = store.cas_txn(put_txn(key, b"two", 0)).await.unwrap();
    assert!(out.succeeded);
    let got = store.range(point_query(key)).await.unwrap();
    let kv = &got.kvs[0];
    assert_eq!(kv.version, 1);
    assert_eq!(kv.create_revision, out.revision);
    assert!(kv.mod_revision > r1);
    let historical = store
        .range(point_query_at(key, deleted.revision))
        .await
        .unwrap();
    assert_eq!(historical.count, 0);
    assert!(historical.kvs.is_empty());
}

#[tokio::test]
async fn test_concurrent_cas() {
    let s = Arc::new(new_store().await);
    let key = b"/registry/pods/contended";
    let (a, b) = join!(
        s.cas_txn(put_txn(key, b"a", 0)),
        s.cas_txn(put_txn(key, b"b", 0))
    );
    let wins: usize = [a, b]
        .iter()
        .map(|result| usize::from(matches!(result, Ok(outcome) if outcome.succeeded)))
        .sum();
    assert_eq!(wins, 1);
    let got = s.range(point_query(key)).await.unwrap();
    assert_eq!(got.count, 1);
    let value = got.kvs[0].value.clone();
    assert!(value == Bytes::from_static(b"a") || value == Bytes::from_static(b"b"));
}

#[tokio::test]
async fn test_single_chunk_length() {
    let store = new_store().await;
    let key = Bytes::from_static(b"/registry/pods/single-chunk");
    let value = b"value";
    let written = store.cas_txn(put_txn(&key, value, 0)).await.unwrap();
    let commit = store.cluster.codec.versionstamp(written.revision);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    for expected in [value.len() - 1, value.len() + 1] {
        assert!(matches!(
            read_value(&tx, &store.cluster.layout, &key, commit, expected, 1).await,
            Err(Error::DataLoss(_))
        ));
    }
    assert_eq!(
        store.range(point_query(&key)).await.unwrap().kvs[0].value,
        Bytes::from_static(value)
    );
}

#[tokio::test]
async fn test_large_value() {
    let store = new_store().await;
    let key = b"/registry/pods/big-object";
    let mut value = Vec::with_capacity(64 * 1024);
    for i in 0..64 * 1024 {
        value.push((i % 253) as u8);
    }
    let out = store.cas_txn(put_txn(key, &value, 0)).await.unwrap();
    assert!(out.succeeded);
    let got = store.range(point_query(key)).await.unwrap();
    assert_eq!(got.count, 1);
    assert_eq!(got.kvs[0].value.to_vec(), value);
    assert_eq!(got.kvs[0].version, 1);

    let mut smaller = vec![7u8; 5000];
    smaller[0] = 9;
    let out = store
        .cas_txn(put_txn(key, &smaller, out.revision))
        .await
        .unwrap();
    assert!(out.succeeded);
    assert_eq!(
        store
            .range(point_query_at(key, out.revision))
            .await
            .unwrap()
            .kvs[0]
            .value
            .to_vec(),
        smaller
    );
}

#[tokio::test]
async fn test_deep_history() {
    let store = new_store().await;
    let key = b"/registry/pods/churn";
    let mut revs = vec![];
    let mut last_rev = 0i64;
    for i in 0..8 {
        let value = vec![i as u8; 3000 + i];
        let out = store.cas_txn(put_txn(key, &value, last_rev)).await.unwrap();
        assert!(out.succeeded);
        last_rev = out.revision;
        revs.push((last_rev, value));
    }
    for (rev, value) in revs {
        let res = store.range(point_query_at(key, rev)).await.unwrap();
        assert_eq!(res.count, 1, "at revision {rev}");
        assert_eq!(res.kvs[0].value.to_vec(), value, "at revision {rev}");
        assert!(res.revision >= rev);
    }
}

#[tokio::test]
async fn test_historical_read() {
    let store = new_store().await;
    let key = b"/registry/pods/old";
    let rev1 = store
        .cas_txn(put_txn(key, b"first", 0))
        .await
        .unwrap()
        .revision;
    store.cas_txn(put_txn(key, b"second", rev1)).await.unwrap();

    let res = store.range(point_query_at(key, rev1)).await.unwrap();
    assert_eq!(res.count, 1);
    assert_eq!(res.kvs[0].value, Bytes::from_static(b"first"));
    assert_eq!(res.kvs[0].mod_revision, rev1);

    let head = store.range(point_query(key)).await.unwrap();
    let rev2 = head.kvs[0].mod_revision;
    store.cas_txn(delete_txn(key, rev2)).await.unwrap();

    assert_eq!(
        store.range(point_query_at(key, rev1)).await.unwrap().count,
        1
    );

    assert_eq!(store.range(point_query(key)).await.unwrap().count, 0);
}

#[tokio::test]
async fn test_compact() {
    let store = new_store().await;
    let rev1 = store
        .cas_txn(put_txn(b"/registry/pods/x", b"v", 0))
        .await
        .unwrap()
        .revision;

    let current = store
        .range(point_query(b"/registry/pods/x"))
        .await
        .unwrap()
        .revision;
    assert!(current >= rev1);
    assert!(matches!(
        store
            .range(point_query_at(b"/registry/pods/x", i64::MAX))
            .await
            .unwrap_err(),
        Error::FutureRevision
    ));
    assert!(matches!(
        store.compact(i64::MAX).await.unwrap_err(),
        Error::FutureRevision
    ));
    assert!(matches!(
        store.compact(0).await.unwrap_err(),
        Error::Invalid(_)
    ));

    let head = store.compact(rev1).await.unwrap();
    assert!(head >= rev1);

    assert!(matches!(
        store.compact(rev1).await.unwrap_err(),
        Error::Compacted
    ));

    assert_eq!(
        store
            .range(point_query_at(b"/registry/pods/x", rev1))
            .await
            .unwrap()
            .count,
        1
    );

    assert!(matches!(
        store
            .range(point_query_at(b"/registry/pods/x", rev1 - 1))
            .await
            .unwrap_err(),
        Error::Compacted
    ));
}

#[tokio::test]
async fn test_value_chunking() {
    let store = new_store().await;
    let key = b"/registry/pods/big";
    let len = CHUNK_SIZE * 8 + 3;
    let mut value = Vec::with_capacity(len);
    for i in 0..len {
        value.push((i % 251) as u8);
    }
    let out = store.cas_txn(put_txn(key, &value, 0)).await.unwrap();
    let got = store.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value.to_vec(), value);

    let cv = store.cluster.codec.versionstamp(out.revision);
    let tx = store.cluster.db.tx(TxOp::TxnCas).expect("transaction");
    let chunk0 = tx
        .get(&store.cluster.layout.pack_value_key(key, cv, 0), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(chunk0.len(), VALUE_HEADER_LEN + CHUNK_SIZE);
    let first = tx
        .get(&store.cluster.layout.pack_value_key(key, cv, 1), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.len(), CHUNK_SIZE);
    let last = tx
        .get(&store.cluster.layout.pack_value_key(key, cv, 8), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(last.len(), 3);
    assert!(
        tx.get(&store.cluster.layout.pack_value_key(key, cv, 9), false)
            .await
            .unwrap()
            .is_none()
    );

    let empty_key = b"/registry/pods/empty";
    let out = store.cas_txn(put_txn(empty_key, b"", 0)).await.unwrap();
    let got = store.range(point_query(empty_key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::new());
    assert_eq!(got.kvs[0].version, 1);
    let cv = store.cluster.codec.versionstamp(out.revision);
    let tx = store.cluster.db.tx(TxOp::TxnCas).expect("transaction");
    let header = tx
        .get(
            &store.cluster.layout.pack_value_key(empty_key, cv, 0),
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.len(), VALUE_HEADER_LEN);
    assert!(
        tx.get(
            &store.cluster.layout.pack_value_key(empty_key, cv, 1),
            false
        )
        .await
        .unwrap()
        .is_none()
    );
}

#[tokio::test]
async fn test_latest_chunk_bounds() {
    let store = new_store().await;
    let k_sub = b"/registry/pods/a-sub-chunk";
    let k_single = b"/registry/pods/b-single-chunk";
    let k_multi = b"/registry/pods/c-multi-chunk";

    let v_sub = vec![0x11u8; CHUNK_SIZE - 1];
    let v_single = vec![0x22u8; CHUNK_SIZE];
    let v_multi = vec![0x33u8; CHUNK_SIZE + 1];

    let r1 = store
        .cas_txn(put_txn(k_sub, &v_sub, 0))
        .await
        .unwrap()
        .revision;
    let _ = store
        .cas_txn(put_txn(k_single, &v_single, 0))
        .await
        .unwrap();
    let _ = store.cas_txn(put_txn(k_multi, &v_multi, 0)).await.unwrap();

    let tx = store.cluster.db.tx(TxOp::Range).expect("transaction");
    for key in [k_sub.as_slice(), k_single.as_slice(), k_multi.as_slice()] {
        let raw = tx
            .get(&store.cluster.layout.pack_latest_key(key), false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw.len(), LATEST_RECORD_LEN);
    }

    assert_eq!(
        store.range(point_query(k_sub)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        v_sub.as_slice()
    );
    assert_eq!(
        store.range(point_query(k_single)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        v_single.as_slice()
    );
    assert_eq!(
        store.range(point_query(k_multi)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        v_multi.as_slice()
    );

    let prefix = store
        .range(RangeQuery::List {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/"),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: 0,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(prefix.kvs.len(), 3);
    assert_eq!(prefix.kvs[0].key.as_ref(), k_sub);
    assert_eq!(prefix.kvs[0].value.as_ref(), v_sub.as_slice());
    assert_eq!(prefix.kvs[1].key.as_ref(), k_single);
    assert_eq!(prefix.kvs[1].value.as_ref(), v_single.as_slice());
    assert_eq!(prefix.kvs[2].key.as_ref(), k_multi);
    assert_eq!(prefix.kvs[2].value.as_ref(), v_multi.as_slice());

    let overwrite = store
        .cas_txn(CasTxn {
            key: Bytes::from_static(k_sub),
            compare: Compare::Mod(r1),
            then: Mutation::Put {
                value: Bytes::from(v_multi.clone()),
                lease: 0,
            },
            get_on_failure: false,
        })
        .await
        .unwrap();
    assert!(overwrite.succeeded);
    assert!(overwrite.revision > r1);
    assert_eq!(
        store.range(point_query(k_sub)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        v_multi.as_slice()
    );

    let hist = store.range(point_query_at(k_sub, r1)).await.unwrap();
    assert_eq!(hist.kvs[0].mod_revision, r1);
    assert_eq!(hist.kvs[0].value.as_ref(), v_sub.as_slice());
}

#[tokio::test]
async fn test_compact_revision_cache() {
    let cluster_id = random_cluster();
    let store = shared_store(cluster_id).await;
    assert_eq!(store.cached_compact_revision(), 0);

    let r1 = store
        .cas_txn(put_txn(b"/registry/pods/compact-cache", b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = store
        .cas_txn(put_txn(b"/registry/pods/compact-cache", b"v2", r1))
        .await
        .unwrap()
        .revision;
    store.compact(r1).await.unwrap();
    assert_eq!(store.cached_compact_revision(), r1);

    let tx = store.cluster.db.tx(TxOp::Compact).unwrap();
    tx.set(
        &store.cluster.layout.pack_meta_key(Meta::CompactRevision),
        &crate::layout::encode_i64(r2),
    );
    tx.commit().await.unwrap();

    assert_eq!(store.cached_compact_revision(), r1);
    assert_eq!(store.compact_revision().await.unwrap(), r2);
    assert_eq!(store.cached_compact_revision(), r2);

    step_down_store(&store).await.unwrap();
    let reopened = shared_store(cluster_id).await;
    assert_eq!(reopened.cached_compact_revision(), r2);
}

#[tokio::test]
async fn test_stale_leader_historical_read() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    let cfg = ElectionConfig::default();
    let base = cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let first = election::campaign_until_leader(&db, &layout, cfg, stop_rx)
        .await
        .unwrap()
        .unwrap();
    let old_range_store = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::clone(&first.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();
    let old_watch_store = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::clone(&first.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();

    let key = b"/registry/pods/stale-historical";
    let r1 = old_range_store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = old_range_store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;

    let second = election::try_campaign(&db, &layout, cfg, [7; 16], 1, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.fence.epoch(), 2);
    let new_store = open_mvcc_leader(
        ClusterDb::new(db, cluster_id, base),
        Arc::clone(&second.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();

    let r3 = new_store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;
    new_store.compact(r3).await.unwrap();
    for bucket in 0..new_store.change_buckets() as i64 {
        let mut cursor = None;
        while let Some(next) = new_store
            .reclaim_step(bucket, cursor.as_deref(), r3)
            .await
            .unwrap()
            .into_next()
        {
            cursor = Some(next);
        }
    }
    assert!(!value_version_exists(&new_store, key, r1).await);
    assert_eq!(old_range_store.cached_compact_revision(), 0);
    assert_eq!(old_watch_store.cached_compact_revision(), 0);
    assert!(!old_range_store.fence.is_lost());
    assert!(!old_watch_store.fence.is_lost());

    let range_err = old_range_store
        .range(point_query_at(key, r1))
        .await
        .unwrap_err();
    assert!(matches!(range_err, Error::Compacted));
    assert_eq!(old_range_store.cached_compact_revision(), r3);

    assert_eq!(old_watch_store.cached_compact_revision(), 0);
    let page = old_watch_store
        .change_page(
            r1,
            r3,
            None,
            true,
            ChangePageLimit {
                page_bytes: WatchConfig::default().page_bytes,
                bucket_page: WatchConfig::default().bucket_page,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.compact_revision, r3);
    assert_eq!(page.revision, r3 - 1);
    assert!(page.events.is_empty());
    assert_eq!(old_watch_store.cached_compact_revision(), r3);

    let live_tx = new_store.cluster.db.tx(TxOp::Range).unwrap();
    let first_rv = live_tx.get_read_version().await.unwrap();
    let first_rev = new_store.cluster.codec.max_revision(first_rv);
    let r4 = new_store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    assert!(r4 > first_rev);
    new_store.compact(r4).await.unwrap();
    let (begin, end) = new_store.cluster.layout.latest_range(key, None);
    let current_page = new_store
        .collect_tx_for_test(
            &live_tx,
            CollectWindowInput {
                bounds: (&begin, &end),
                snapshot: SnapshotSource::Latest,
                limit: None,
                fetch_value: true,
                deadline: tokio::time::Instant::now() + Duration::from_secs(2),
                max_batches: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(current_page.snapshot.read_revision, first_rev);
    assert_eq!(current_page.kvs.len(), 1);
    assert_eq!(current_page.kvs[0].value.as_ref(), b"v3");
}

#[tokio::test]
async fn test_cas_speculative_cache() {
    let hints_only = bootstrap_store_with_mvcc(
        fdb(),
        random_cluster(),
        MvccConfig {
            commit_cache_entries: 1024,
            value_cache_entries: 0,
            ..MvccConfig::default()
        },
    )
    .await
    .unwrap();

    let key = b"/registry/pods/spec-single";
    let v1 = vec![b'a'; 4096];
    let r1 = hints_only
        .cas_txn(put_txn(key, &v1, 0))
        .await
        .unwrap()
        .revision;
    assert_eq!(
        hints_only
            .cache
            .commit_hint_for_test(key)
            .map(|h| (h.commit, h.chunks)),
        Some((hints_only.cluster.codec.versionstamp(r1), 1))
    );
    let got = hints_only.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value.as_ref(), v1.as_slice());

    let v2 = vec![b'b'; 20 * 1024];
    let r2 = hints_only
        .cas_txn(put_txn(key, &v2, r1))
        .await
        .unwrap()
        .revision;
    assert_eq!(
        hints_only
            .cache
            .commit_hint_for_test(key)
            .map(|h| (h.commit, h.chunks)),
        Some((hints_only.cluster.codec.versionstamp(r2), 3))
    );
    let got = hints_only.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value.as_ref(), v2.as_slice());

    let mut failed = put_txn(key, b"unused", r1);
    failed.get_on_failure = true;
    let out = hints_only.cas_txn(failed).await.unwrap();
    assert!(!out.succeeded);
    assert_eq!(out.kv.unwrap().value.as_ref(), v2.as_slice());

    let over = vec![b'c'; 70 * 1024];
    let r3 = hints_only
        .cas_txn(put_txn(key, &over, r2))
        .await
        .unwrap()
        .revision;
    assert!(hints_only.cache.speculative_hint(key).is_none());
    let got = hints_only.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value.as_ref(), over.as_slice());

    let r4 = hints_only
        .cas_txn(put_txn(key, b"", r3))
        .await
        .unwrap()
        .revision;
    let got = hints_only.range(point_query(key)).await.unwrap();
    assert!(got.kvs[0].value.is_empty());

    hints_only.compact(r4).await.unwrap();
    for bucket in 0..hints_only.change_buckets() as i64 {
        let mut cursor = None;
        while let Some(next) = hints_only
            .reclaim_step(bucket, cursor.as_deref(), r4)
            .await
            .unwrap()
            .into_next()
        {
            cursor = Some(next);
        }
    }
    assert!(!value_version_exists(&hints_only, key, r1).await);

    let v5 = b"after-stale-hint";
    let r5 = hints_only
        .cas_txn(put_txn(key, v5, r4))
        .await
        .unwrap()
        .revision;
    hints_only
        .cache
        .evict_up_to(key, hints_only.cluster.codec.versionstamp(r5));
    hints_only.cache.record_commit_hint(
        key,
        super::super::cache::CommitHint {
            commit: hints_only.cluster.codec.versionstamp(r1),
            chunks: 1,
        },
    );
    let got = hints_only.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value.as_ref(), v5);
    assert_eq!(
        hints_only.cache.commit_hint_for_test(key).map(|h| h.commit),
        Some(hints_only.cluster.codec.versionstamp(r5))
    );

    let corrupt_key = b"/registry/pods/spec-corrupt";
    let cr1 = hints_only
        .cas_txn(put_txn(corrupt_key, b"good", 0))
        .await
        .unwrap()
        .revision;
    let tx = hints_only.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(&hints_only.cluster.layout.pack_value_key(
        corrupt_key,
        hints_only.cluster.codec.versionstamp(cr1),
        0,
    ));
    tx.commit().await.unwrap();

    let no_else = put_txn(corrupt_key, b"wont-run", cr1 + 100);
    let out = hints_only.cas_txn(no_else).await.unwrap();
    assert!(!out.succeeded);
    assert!(out.kv.is_none());

    let bad_lease = CasTxn {
        key: Bytes::from_static(corrupt_key),
        compare: Compare::Mod(cr1),
        then: Mutation::Put {
            value: Bytes::from_static(b"x"),
            lease: 999_999,
        },
        get_on_failure: false,
    };
    assert!(matches!(
        hints_only.cas_txn(bad_lease).await,
        Err(Error::LeaseNotFound)
    ));
    assert!(matches!(
        hints_only.range(point_query(corrupt_key)).await,
        Err(Error::DataLoss(_))
    ));

    let store = new_store().await;
    let lkey = b"/registry/pods/leased";
    let expiry = now_ms() - 1;
    let lease_id = store.put_lease(5, expiry).await.unwrap();
    let put_leased = CasTxn {
        key: Bytes::from_static(lkey),
        compare: Compare::Mod(0),
        then: Mutation::Put {
            value: Bytes::from_static(b"ephemeral"),
            lease: lease_id,
        },
        get_on_failure: false,
    };
    store.cas_txn(put_leased).await.unwrap();
    assert!(store.cache.has_value_for_test(lkey));
    let step = store
        .revoke_lease_step(
            &mut super::super::ExpiredLease::for_test(lease_id, expiry),
            100,
            1024 * 1024,
        )
        .await
        .unwrap();
    assert_eq!(step, super::super::RevokeStep::Done);
    assert!(!store.cache.has_value_for_test(lkey));
    assert!(store.cache.commit_hint_for_test(lkey).is_none());

    let race_key = b"/registry/pods/spec-race";
    let rr1 = store
        .cas_txn(put_txn(race_key, b"race-val", 0))
        .await
        .unwrap()
        .revision;
    let commit = store.cluster.codec.versionstamp(rr1);
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    let meta = crate::layout::KeyValueMeta {
        commit,
        mod_rev: rr1,
        create_rev: rr1,
        version: 1,
        raw_len: 8,
        chunks: 1,
        lease: 0,
    };
    let hint = super::super::cache::CommitHint { commit, chunks: 1 };
    let spec_slot = std::pin::pin!(Some(async {
        Err::<super::super::value::SpeculativeValue, Error>(Error::data_loss(
            "observed corruption",
            race_key,
        ))
    }));
    let ((), pending) =
        super::super::drive_with_speculative(async { Ok::<_, Error>(()) }, Some(hint), spec_slot)
            .await
            .unwrap();
    assert!(store.cache.has_value_for_test(race_key));
    assert!(matches!(
        store
            .resolve_live_value(&tx, &Bytes::from_static(race_key), &meta, pending)
            .await,
        Err(Error::DataLoss(_))
    ));
}
