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
    CHUNK_SIZE, ChangeRecord, LATEST_HEADER_LEN, LATEST_INLINE_MAX_BYTES, LATEST_MAX_BYTES,
    LatestRecord, Layout, Meta, OP_DELETE, OP_PUT, VALUE_HEADER_LEN,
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
    let mut query = point_query(key);
    query.revision = deleted.revision;
    let historical = store.range(query).await.unwrap();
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
    let mut q = point_query(key);
    q.revision = out.revision;
    assert_eq!(store.range(q).await.unwrap().kvs[0].value.to_vec(), smaller);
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
        let mut q = point_query(key);
        q.revision = rev;
        let res = store.range(q).await.unwrap();
        assert_eq!(res.count, 1, "at revision {rev}");
        assert_eq!(res.kvs[0].value.to_vec(), value, "at revision {rev}");
        assert!(res.revision >= rev);
    }
    let mut q = point_query(key);
    q.count_only = true;
    assert_eq!(store.range(q).await.unwrap().count, 1);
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

    let mut q = point_query(key);
    q.revision = rev1;
    let res = store.range(q).await.unwrap();
    assert_eq!(res.count, 1);
    assert_eq!(res.kvs[0].value, Bytes::from_static(b"first"));
    assert_eq!(res.kvs[0].mod_revision, rev1);

    let head = store.range(point_query(key)).await.unwrap();
    let rev2 = head.kvs[0].mod_revision;
    store.cas_txn(delete_txn(key, rev2)).await.unwrap();

    let mut q = point_query(key);
    q.revision = rev1;
    assert_eq!(store.range(q).await.unwrap().count, 1);

    let mut q = point_query(key);
    q.revision = 0;
    assert_eq!(store.range(q).await.unwrap().count, 0);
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
    let mut future = point_query(b"/registry/pods/x");
    future.revision = i64::MAX;
    assert!(matches!(
        store.range(future).await.unwrap_err(),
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

    let mut q = point_query(b"/registry/pods/x");
    q.revision = rev1;
    assert_eq!(store.range(q).await.unwrap().count, 1);

    let mut q = point_query(b"/registry/pods/x");
    q.revision = rev1 - 1;
    assert!(matches!(
        store.range(q).await.unwrap_err(),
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
async fn test_latest_inline_bounds() {
    let store = new_store().await;
    let k_inline = b"/registry/pods/a-inline-max";
    let k_non_inline = b"/registry/pods/b-non-inline-min";
    let k_single = b"/registry/pods/c-non-inline-single";
    let k_multi = b"/registry/pods/d-non-inline-multi";

    let v_inline = vec![0x11u8; LATEST_INLINE_MAX_BYTES];
    let v_non_inline = vec![0x19u8; LATEST_INLINE_MAX_BYTES + 1];
    let v_single = vec![0x22u8; CHUNK_SIZE];
    let v_multi = vec![0x33u8; CHUNK_SIZE + 1];

    let r1 = store
        .cas_txn(put_txn(k_inline, &v_inline, 0))
        .await
        .unwrap()
        .revision;
    let _ = store
        .cas_txn(put_txn(k_non_inline, &v_non_inline, 0))
        .await
        .unwrap();
    let _ = store
        .cas_txn(put_txn(k_single, &v_single, 0))
        .await
        .unwrap();
    let _ = store.cas_txn(put_txn(k_multi, &v_multi, 0)).await.unwrap();

    let tx = store.cluster.db.tx(TxOp::Range).expect("transaction");
    let raw_inline = tx
        .get(&store.cluster.layout.pack_latest_key(k_inline), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_inline.len(), LATEST_MAX_BYTES);
    assert!(
        LatestRecord::decode(&raw_inline, k_inline)
            .unwrap()
            .inline_value
            .is_some()
    );

    let raw_non_inline = tx
        .get(&store.cluster.layout.pack_latest_key(k_non_inline), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_non_inline.len(), LATEST_HEADER_LEN);
    assert!(
        LatestRecord::decode(&raw_non_inline, k_non_inline)
            .unwrap()
            .inline_value
            .is_none()
    );

    let raw_single = tx
        .get(&store.cluster.layout.pack_latest_key(k_single), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_single.len(), LATEST_HEADER_LEN);
    assert!(
        LatestRecord::decode(&raw_single, k_single)
            .unwrap()
            .inline_value
            .is_none()
    );

    assert_eq!(
        store.range(point_query(k_inline)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        v_inline.as_slice()
    );
    assert_eq!(
        store.range(point_query(k_non_inline)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        v_non_inline.as_slice()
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
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/"),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: 0,
            limit: 0,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap();
    assert_eq!(prefix.kvs.len(), 4);
    assert_eq!(prefix.kvs[0].key.as_ref(), k_inline);
    assert_eq!(prefix.kvs[0].value.as_ref(), v_inline.as_slice());
    assert_eq!(prefix.kvs[1].key.as_ref(), k_non_inline);
    assert_eq!(prefix.kvs[1].value.as_ref(), v_non_inline.as_slice());
    assert_eq!(prefix.kvs[2].key.as_ref(), k_single);
    assert_eq!(prefix.kvs[2].value.as_ref(), v_single.as_slice());
    assert_eq!(prefix.kvs[3].key.as_ref(), k_multi);
    assert_eq!(prefix.kvs[3].value.as_ref(), v_multi.as_slice());

    let overwrite = store
        .cas_txn(CasTxn {
            key: Bytes::from_static(k_inline),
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
        store.range(point_query(k_inline)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        v_multi.as_slice()
    );

    let hist = store
        .range(RangeQuery {
            span: KeySpan::Point(Bytes::from_static(k_inline)),
            revision: r1,
            limit: 0,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap();
    assert_eq!(hist.kvs[0].mod_revision, r1);
    assert_eq!(hist.kvs[0].value.as_ref(), v_inline.as_slice());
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
        .range(RangeQuery {
            revision: r1,
            ..point_query(key)
        })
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
    let query = point_query(key);
    let current_page = new_store
        .read_tx_for_test(
            &live_tx,
            AttemptInput {
                query: &query,
                bounds: (&begin, &end),
                snapshot_on_entry: None,
                known_total_on_entry: None,
                counter_target: None,
                outer_kvs_len: 0,
                deadline: tokio::time::Instant::now() + Duration::from_secs(2),
                max_batches: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(current_page.snapshot.read_revision, first_rev);
    assert_eq!(current_page.values.len(), 1);
    assert_eq!(current_page.values[0].value.as_ref(), b"v3");
}
