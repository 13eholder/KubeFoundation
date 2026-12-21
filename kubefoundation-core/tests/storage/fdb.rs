// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use futures::future::join_all;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Context;
use std::time::Duration;
use tokio::time::timeout;

use bytes::Bytes;
use metrics::{
    Counter, CounterFn, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};

use super::ChangeCursor;
use super::Mvcc;
use super::compact::ReclaimStep;
use super::lease::{ExpiredLease, ExpiredLeases, RevokeStep};
use crate::cluster_meta::ClusterDb;
use crate::command::{
    CasTxn, Compare, EventType, KeySpan, KeyValue, Mutation, RangeQuery, RangeResult,
};
use crate::commit::CommitTracker;
use crate::compactor::{Compactor, run_compactor};
use crate::config::{CompactorConfig, ElectionConfig, FdbConfig, MvccConfig, WatchConfig};
use crate::error::NOT_COMMITTED;
use crate::fdb::{
    Fdb, RangeOption, StreamingMode, Tx, TxBudget, TxOp, WritePolicy, WriteStep, start,
};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LATEST_RECORD_LEN, LEADER_STATE_VACANT, LatestRecord, Layout,
    LeaderEpochRecord, Meta, OP_PUT, ValueHeader, WRITE_BARRIER_SLOTS, encode_i64, encode_u64,
};
use crate::util::{fnv1a32, now_ms};
use crate::{ClusterSession, Config, Error};

const CLUSTER_FILE: &str = "../var/fdb.cluster";

fn random_cluster() -> u64 {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("getrandom");
    u64::from_le_bytes(bytes) | (1 << 63)
}

#[derive(Default)]
struct CounterCell(AtomicU64);

impl CounterFn for CounterCell {
    fn increment(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }

    fn absolute(&self, value: u64) {
        self.0.store(value, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct HistogramCount(AtomicU64);

impl HistogramFn for HistogramCount {
    fn record(&self, _value: f64) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct RangeMetrics {
    range_tx_ok: Arc<HistogramCount>,
    splits: Arc<CounterCell>,
    split_subranges: Arc<CounterCell>,
    range_reads: Arc<CounterCell>,
    range_keys: Arc<CounterCell>,
    cas_reads: Arc<CounterCell>,
    watch_gets: Arc<CounterCell>,
    watch_ranges: Arc<CounterCell>,
}

impl RangeMetrics {
    fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.range_tx_ok.0.load(Ordering::Relaxed),
            self.splits.0.load(Ordering::Relaxed),
            self.split_subranges.0.load(Ordering::Relaxed),
        )
    }
}

impl Recorder for RangeMetrics {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        match key.name() {
            "kubefoundation_tx_keys_fetched_total"
                if key
                    .labels()
                    .any(|l| l.key() == "op" && l.value() == "range") =>
            {
                Counter::from_arc(Arc::clone(&self.range_keys))
            }
            "kubefoundation_tx_fdb_ops_total" => {
                let label = |name| key.labels().find(|l| l.key() == name).map(|l| l.value());
                match (label("op"), label("cmd")) {
                    (Some("range"), Some("get_range")) => {
                        Counter::from_arc(Arc::clone(&self.range_reads))
                    }
                    (Some("txn_cas"), Some("get_range")) => {
                        Counter::from_arc(Arc::clone(&self.cas_reads))
                    }
                    (Some("watch_sync"), Some("get")) => {
                        Counter::from_arc(Arc::clone(&self.watch_gets))
                    }
                    (Some("watch_sync"), Some("get_range")) => {
                        Counter::from_arc(Arc::clone(&self.watch_ranges))
                    }
                    _ => Counter::noop(),
                }
            }
            "kubefoundation_range_splits_total" => Counter::from_arc(Arc::clone(&self.splits)),
            "kubefoundation_range_split_subranges_total" => {
                Counter::from_arc(Arc::clone(&self.split_subranges))
            }
            _ => Counter::noop(),
        }
    }

    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }

    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        if key.name() == "kubefoundation_tx_duration_seconds"
            && key
                .labels()
                .any(|l| l.key() == "op" && l.value() == "range")
            && key
                .labels()
                .any(|l| l.key() == "outcome" && l.value() == "ok")
        {
            Histogram::from_arc(Arc::clone(&self.range_tx_ok))
        } else {
            Histogram::noop()
        }
    }
}

async fn observe_range_metrics<F: Future>(fut: F) -> (F::Output, (u64, u64, u64)) {
    let recorder = RangeMetrics::default();
    let mut fut = std::pin::pin!(fut);
    let out = std::future::poll_fn(|cx: &mut Context<'_>| {
        metrics::with_local_recorder(&recorder, || fut.as_mut().poll(cx))
    })
    .await;
    (out, recorder.snapshot())
}

fn open_fdb() -> Fdb {
    let cfg = FdbConfig {
        cluster_file: CLUSTER_FILE.to_string(),
        ..FdbConfig::default()
    };
    let dbs = start(&cfg).expect("var/fdb.cluster unreachable; run scripts/start-fdb.sh");
    Fdb::new(dbs)
}

async fn bootstrap_store(mvcc: MvccConfig) -> Mvcc {
    let db = open_fdb();
    let cluster = ClusterDb::open(db, random_cluster()).await.unwrap();
    elect_store(cluster, mvcc).await
}

async fn elect_store(cluster: ClusterDb, mvcc: MvccConfig) -> Mvcc {
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let leadership = timeout(
        Duration::from_secs(10),
        crate::election::campaign_until_leader(
            &cluster.db,
            &cluster.layout,
            ElectionConfig::default(),
            stop_rx,
        ),
    )
    .await
    .expect("election timed out")
    .unwrap()
    .unwrap();
    let (head, compact) = Mvcc::read_head(&cluster).await.unwrap();
    let tracker = Arc::new(CommitTracker::new(
        head,
        WatchConfig::default().publish_buffer_bytes,
    ));
    Mvcc::open_leader(
        cluster,
        Arc::clone(&leadership.fence),
        mvcc,
        tracker,
        compact,
    )
}

async fn change_term(store: &Mvcc) -> Mvcc {
    let cluster = &store.cluster;
    crate::election::step_down(&cluster.db, &cluster.layout, &store.fence)
        .await
        .unwrap();
    let next = elect_store(cluster.clone(), MvccConfig::default()).await;
    assert!(next.fence.epoch() > store.fence.epoch());
    next
}

fn create(key: &[u8], lease: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Mod(0),
        then: Mutation::Put {
            value: Bytes::from_static(b"v"),
            lease,
        },
        get_on_failure: false,
    }
}

async fn prepared_create(store: &Mvcc, key: &[u8], lease: i64) -> Tx {
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut txn = store.new_txn(&tx);
    let prepared = store
        .prepare_cas(&mut txn, &create(key, lease))
        .await
        .unwrap();
    assert!(matches!(prepared, WriteStep::Commit(_)));
    tx
}

async fn cas_put(store: &Mvcc, key: &[u8], expected_mod: i64, value: &[u8], lease: i64) -> i64 {
    let res = store
        .cas_txn(CasTxn {
            key: Bytes::copy_from_slice(key),
            compare: Compare::Mod(expected_mod),
            then: Mutation::Put {
                value: Bytes::copy_from_slice(value),
                lease,
            },
            get_on_failure: false,
        })
        .await
        .unwrap();
    assert!(res.succeeded);
    res.revision
}

async fn cas_del(store: &Mvcc, key: &[u8], expected_mod: i64) -> i64 {
    let res = store
        .cas_txn(CasTxn {
            key: Bytes::copy_from_slice(key),
            compare: Compare::Mod(expected_mod),
            then: Mutation::Delete,
            get_on_failure: false,
        })
        .await
        .unwrap();
    assert!(res.succeeded);
    res.revision
}

async fn range_empty(store: &Mvcc, begin: Vec<u8>, end: Vec<u8>) -> bool {
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    let opt = RangeOption {
        begin: foundationdb::KeySelector::first_greater_or_equal(begin),
        end: foundationdb::KeySelector::first_greater_or_equal(end),
        limit: Some(1),
        mode: StreamingMode::Exact,
        ..RangeOption::default()
    };
    tx.get_range(&opt, 1, true).await.unwrap().is_empty()
}

#[tokio::test]
async fn test_schema_mismatch() {
    let db = open_fdb();
    let cluster_id = random_cluster();
    let layout = Layout::new(cluster_id);
    db.write(
        TxOp::ClusterMeta,
        WritePolicy::ReplaySafe,
        TxBudget::Op,
        &layout,
        |tx, layout| {
            Box::pin(async move {
                tx.set(&layout.pack_meta_key(Meta::Base), &encode_i64(100));
                tx.set(&layout.pack_meta_key(Meta::Schema), &encode_u64(21));
                Ok(WriteStep::Commit(()))
            })
        },
    )
    .await
    .unwrap();

    assert!(matches!(
        ClusterDb::open(db, cluster_id).await,
        Err(Error::Internal(_))
    ));
}

async fn chunk_store() -> Mvcc {
    bootstrap_store(MvccConfig {
        scan_batch: 32,
        value_cache_bytes: CHUNK_SIZE,
        ..MvccConfig::default()
    })
    .await
}

#[tokio::test]
async fn test_missing_value_chunk() {
    let store = chunk_store().await;

    let chunked_key = b"/registry/pods/default/chunked";
    let payload = vec![0x55u8; CHUNK_SIZE * 2 + 17];
    let r1 = cas_put(&store, chunked_key, 0, &payload, 0).await;
    let commit1 = store.cluster.codec.to_commit(r1);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(&store.cluster.layout.pack_value_key(chunked_key, commit1, 1));
    tx.commit().await.unwrap();
    assert!(matches!(
        store
            .range(RangeQuery::Point {
                key: Bytes::from_static(chunked_key),
                revision: 0,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_historical_reads_with_missing_chunk() {
    let store = chunk_store().await;
    let payload = vec![0x55u8; CHUNK_SIZE * 2 + 17];

    let historical_key = b"/registry/pods/default/chunked-history";
    let revision = cas_put(&store, historical_key, 0, &payload, 0).await;
    let commit = store.cluster.codec.to_commit(revision);
    cas_put(&store, historical_key, revision, b"new", 0).await;
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(
        &store
            .cluster
            .layout
            .pack_value_key(historical_key, commit, 1),
    );
    tx.commit().await.unwrap();
    assert!(matches!(
        store
            .range(RangeQuery::Point {
                key: Bytes::from_static(historical_key),
                revision,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
    let span = KeySpan::Point(Bytes::from_static(historical_key));
    let count = store
        .range(RangeQuery::Count {
            span: span.clone(),
            revision,
        })
        .await
        .unwrap();
    assert_eq!(count.count, 1);
    let keys = store
        .range(RangeQuery::List {
            span,
            revision,
            keys_only: true,
        })
        .await
        .unwrap();
    assert_eq!(keys.kvs.len(), 1);
    assert_eq!(keys.kvs[0].mod_revision, revision);
    assert!(keys.kvs[0].value.is_empty());
}

#[tokio::test]
async fn test_tombstone_with_orphan_chunk() {
    let store = bootstrap_store(MvccConfig::default()).await;

    let tomb_key = b"/registry/pods/default/tomb";
    let rt1 = cas_put(&store, tomb_key, 0, b"v", 0).await;
    let rt2 = cas_del(&store, tomb_key, rt1).await;
    let _rt3 = cas_put(&store, tomb_key, 0, b"reborn", 0).await;
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store
            .cluster
            .layout
            .pack_value_key(tomb_key, store.cluster.codec.to_commit(rt2), 1),
        b"orphan",
    );
    tx.commit().await.unwrap();
    let deleted = store
        .range(RangeQuery::Point {
            key: Bytes::from_static(tomb_key),
            revision: rt2,
        })
        .await
        .unwrap();
    assert!(deleted.kvs.is_empty());
}

#[tokio::test]
async fn test_negative_counter() {
    let store = bootstrap_store(MvccConfig::default()).await;

    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store.cluster.layout.pack_counter_key(b"/neg/"),
        &encode_i64(-1),
    );
    tx.commit().await.unwrap();
    assert!(matches!(
        store
            .range(RangeQuery::Count {
                span: KeySpan::Range {
                    start: Bytes::from_static(b"/registry/neg/"),
                    end: Bytes::from_static(b"/registry/neg0"),
                },
                revision: 0,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_page_counter_drift() {
    let store = bootstrap_store(MvccConfig::default()).await;

    cas_put(&store, b"/registry/drift/k1", 0, b"a", 0).await;
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store.cluster.layout.pack_counter_key(b"/drift/"),
        &encode_i64(5),
    );
    tx.commit().await.unwrap();
    assert!(matches!(
        store
            .range(RangeQuery::Page {
                span: KeySpan::Range {
                    start: Bytes::from_static(b"/registry/drift/"),
                    end: Bytes::from_static(b"/registry/drift0"),
                },
                revision: 0,
                limit: 2,
                keys_only: false,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_split_page_counter_drift() {
    let store = chunk_store().await;
    let pad = "p".repeat(2000);
    let split_total = 1400usize;
    for chunk_start in (0..split_total).step_by(32) {
        let chunk_end = (chunk_start + 32).min(split_total);
        join_all((chunk_start..chunk_end).map(async |i| {
            let key = format!("/registry/sdrift/{pad}/k{i:04}");
            cas_put(&store, key.as_bytes(), 0, b"x", 0).await
        }))
        .await;
    }

    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store.cluster.layout.pack_counter_key(b"/sdrift/"),
        &encode_i64((split_total + 1) as i64),
    );
    tx.commit().await.unwrap();
    let (res, (range_tx_ok, splits, subranges)) =
        observe_range_metrics(store.range(RangeQuery::Page {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/sdrift/"),
                end: Bytes::from_static(b"/registry/sdrift0"),
            },
            revision: 0,
            limit: (split_total + 1) as i64,
            keys_only: true,
        }))
        .await;
    assert!(range_tx_ok >= 1);
    assert!(splits > 0 && subranges > splits);
    assert!(matches!(res, Err(Error::DataLoss(_))));
}

#[tokio::test]
async fn test_corruption_beyond_page_limit() {
    let store = bootstrap_store(MvccConfig::default()).await;

    cas_put(&store, b"/registry/page/a", 0, b"a", 0).await;
    cas_put(&store, b"/registry/page/b", 0, b"b", 0).await;
    let bad_latest_key = b"/registry/page/c";
    let rl = cas_put(&store, bad_latest_key, 0, b"v", 0).await;
    let corrupt_latest = LatestRecord {
        mod_commit: store.cluster.codec.to_commit(rl),
        header: ValueHeader {
            chunks: 1,
            raw_len: 1,
            ..ValueHeader::tombstone()
        },
    };
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store.cluster.layout.pack_latest_key(bad_latest_key),
        &corrupt_latest.encode(),
    );
    tx.commit().await.unwrap();
    let page = |start, revision, limit| RangeQuery::Page {
        span: KeySpan::Range {
            start: Bytes::from_static(start),
            end: Bytes::from_static(b"/registry/page0"),
        },
        revision,
        limit,
        keys_only: true,
    };
    let first = store.range(page(b"/registry/page/", 0, 2)).await.unwrap();
    assert_eq!((first.kvs.len(), first.count, first.more), (2, 3, true));
    let first = store.range(page(b"/registry/page/", 0, 1)).await.unwrap();
    let second = store
        .range(page(b"/registry/page/a\0", first.revision, 1))
        .await
        .unwrap();
    assert_eq!((second.kvs.len(), second.count, second.more), (1, 2, true));
    assert_eq!(second.kvs[0].key.as_ref(), b"/registry/page/b");
    assert!(matches!(
        store
            .range(RangeQuery::Point {
                key: Bytes::from_static(bad_latest_key),
                revision: 0,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_invalid_latest_record() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let bad_latest_key = b"/registry/page/c";
    cas_put(&store, bad_latest_key, 0, b"v", 0).await;

    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.set(
        &store.cluster.layout.pack_latest_key(bad_latest_key),
        &[0u8; LATEST_RECORD_LEN],
    );
    tx.commit().await.unwrap();
    assert!(matches!(
        store
            .range(RangeQuery::Point {
                key: Bytes::from_static(bad_latest_key),
                revision: 0,
            })
            .await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_invalid_change_record() {
    let store = bootstrap_store(MvccConfig::default()).await;

    let bad_key = b"/registry/pods/default/corrupt-change";
    let rc = cas_put(&store, bad_key, 0, b"v", 0).await;
    let commit_c = store.cluster.codec.to_commit(rc);
    let (begin, end) = store.cluster.layout.change_commit_range(commit_c, commit_c);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let rows = tx
        .get_range(
            &RangeOption {
                begin: foundationdb::KeySelector::first_greater_or_equal(begin),
                end: foundationdb::KeySelector::first_greater_or_equal(end),
                mode: StreamingMode::WantAll,
                ..RangeOption::default()
            },
            1,
            true,
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    tx.set(rows[0].key(), b"corrupt");
    tx.commit().await.unwrap();
    assert!(matches!(
        store
            .change_page(rc, rc, 1024 * 1024, &mut ChangeCursor::default())
            .await,
        Err(Error::DataLoss(_))
    ));
}

#[tokio::test]
async fn test_leadership_after_failed_startup() {
    let db = open_fdb();
    let broken_cluster = random_cluster();
    let cfg_text = format!(
        "cluster_id = {broken_cluster}\n\
         [listen]\nclient = '127.0.0.1:12379'\n\
         [fdb]\ncluster_file = '{CLUSTER_FILE}'\n"
    );
    let broken_cfg = Config::load(&cfg_text).unwrap();
    let broken_session = ClusterSession::open(&broken_cfg).await.unwrap();
    let broken_layout = Layout::new(broken_cluster);
    let clear_tx = db.tx(TxOp::ClusterMeta).unwrap();
    clear_tx.clear(&broken_layout.pack_meta_key(Meta::CompactRevision));
    clear_tx.commit().await.unwrap();

    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    assert!(matches!(
        timeout(Duration::from_secs(10), broken_session.campaign(stop_rx))
            .await
            .expect("failed startup timed out"),
        Err(Error::DataLoss(_))
    ));
    let verify_tx = db.tx(TxOp::Range).unwrap();
    let epoch_raw = verify_tx
        .get(&broken_layout.pack_meta_key(Meta::LeaderEpoch), true)
        .await
        .unwrap()
        .expect("leader epoch written before open_leader failed");
    let epoch_rec =
        LeaderEpochRecord::decode(&epoch_raw, Meta::LeaderEpoch.name().as_bytes()).unwrap();
    assert_eq!(epoch_rec.state, LEADER_STATE_VACANT);
}

#[tokio::test]
async fn test_deposed_leader_compact_revision() {
    let old = bootstrap_store(MvccConfig::default()).await;
    let revision = cas_put(&old, b"/registry/pods/fenced", 0, b"v", 0).await;
    let next = change_term(&old).await;
    next.compact(revision).await.unwrap();

    assert!(matches!(
        old.compact_revision().await,
        Err(Error::LeadershipLost)
    ));
    assert_eq!(old.cached_compact_revision(), 0);
    assert_eq!(next.compact_revision().await.unwrap(), revision);
}

#[tokio::test]
async fn test_deposed_leader_lease_scan() {
    let old = bootstrap_store(MvccConfig::default()).await;
    let next = change_term(&old).await;
    let expiry = now_ms() - 1;
    let id = next.put_lease(expiry).await.unwrap();

    assert!(matches!(
        old.find_expired_leases(expiry, 16).await,
        Err(Error::LeadershipLost)
    ));
    assert_eq!(
        next.find_expired_leases(expiry, 16).await.unwrap(),
        ExpiredLeases::Expired(vec![ExpiredLease::for_test(id, expiry)])
    );
}

#[tokio::test]
async fn test_deposed_leader_lease_index() {
    let old = bootstrap_store(MvccConfig::default()).await;
    let next = change_term(&old).await;

    let result = old.put_lease(now_ms() + 30_000).await;

    assert!(matches!(result, Err(Error::LeadershipLost)));
    assert_eq!(
        next.find_expired_leases(i64::MAX, 16).await.unwrap(),
        ExpiredLeases::NextExpiry(None)
    );
}

#[tokio::test]
async fn test_inflight_write_during_takeover() {
    let old = bootstrap_store(MvccConfig::default()).await;
    let key = b"/registry/pods/fenced";
    let pending = prepared_create(&old, key, 0).await;
    let next = change_term(&old).await;

    let error = pending.commit().await.unwrap_err();

    assert_eq!(error.code(), NOT_COMMITTED);
    let layout = &next.cluster.layout;
    let tx = next.cluster.db.tx(TxOp::Range).unwrap();
    for k in [
        layout.pack_latest_key(key),
        layout.pack_counter_key(b"/pods/"),
    ] {
        assert!(tx.get(&k, true).await.unwrap().is_none());
    }
    let (start, end) = layout.value_range(key);
    assert!(range_empty(&next, start, end).await);
    let (start, end) = layout.change_range();
    assert!(range_empty(&next, start, end).await);
    cas_put(&next, key, 0, b"live", 0).await;
}

#[tokio::test]
async fn test_reclaim_recreation_conflict() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let live = b"/registry/pods/reclaim/live";
    let dead = b"/registry/pods/reclaim/dead";
    let race = b"/registry/pods/reclaim/race";
    let later = b"/registry/pods/reclaim/late";
    for key in [live, dead, race, later] {
        let rev = cas_put(&store, key, 0, b"old", 0).await;
        cas_del(&store, key, rev).await;
    }
    let live_rev = cas_put(&store, live, 0, b"new", 0).await;
    let dead_rev = cas_put(&store, dead, 0, b"temporary", 0).await;
    cas_del(&store, dead, dead_rev).await;
    let boundary = cas_put(&store, later, 0, b"keep", 0).await;
    let later_del = cas_del(&store, later, boundary).await;
    store.compact(boundary).await.unwrap();

    let layout = &store.cluster.layout;
    let codec = store.cluster.codec;
    let (begin, end) = layout.change_compact_range(codec.to_commit(boundary));
    let stale = store.cluster.db.tx(TxOp::CompactReclaim).unwrap();
    let prepared = store
        .prepare_reclaim_for_test(&stale, &begin, &end)
        .await
        .unwrap();
    assert_eq!(prepared, ReclaimStep::Done { rows: 11 });
    let race_rev = cas_put(&store, race, 0, b"after", 0).await;
    assert_eq!(stale.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(store.reclaim_step(&begin, &end).await.unwrap(), prepared);
    assert!(range_empty(&store, begin, end).await);

    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    assert!(
        tx.get(&layout.pack_latest_key(dead), true)
            .await
            .unwrap()
            .is_none()
    );
    let (begin, end) = layout.value_range(dead);
    assert!(range_empty(&store, begin, end).await);
    for (key, rev) in [(live, live_rev), (race, race_rev), (later, later_del)] {
        let raw = tx
            .get(&layout.pack_latest_key(key), true)
            .await
            .unwrap()
            .unwrap();
        let latest = LatestRecord::decode(&raw, key).unwrap();
        assert_eq!(latest.mod_commit, codec.to_commit(rev));
        assert_eq!(latest.is_tombstone(), key == later);
        let retained = if key == later { boundary } else { rev };
        let (start, _) = layout.value_range(key);
        let (keep, end) = layout.value_version_range(key, codec.to_commit(retained));
        assert!(range_empty(&store, start, keep.clone()).await);
        assert!(!range_empty(&store, keep, end).await);
    }
}

#[tokio::test]
async fn test_reclaim_split_history() {
    let store = bootstrap_store(MvccConfig {
        value_cache_bytes: 1,
        ..Default::default()
    })
    .await;
    let key = b"/registry/pods/reclaim/split";
    let first = cas_put(&store, key, 0, b"old", 0).await;
    let deleted = cas_del(&store, key, first).await;
    let reborn = cas_put(&store, key, 0, b"reborn", 0).await;
    let updated = cas_put(&store, key, reborn, b"kept", 0).await;
    let boundary = cas_put(&store, key, updated, b"latest", 0).await;
    store.compact(boundary).await.unwrap();

    let layout = &store.cluster.layout;
    let codec = store.cluster.codec;
    let (begin, end) = layout.change_compact_range(codec.to_commit(boundary));
    let split = layout.change_commit_end(codec.to_commit(deleted));
    for (start, stop) in [(&split, &end), (&begin, &split)] {
        assert_eq!(
            store.reclaim_step(start, stop).await.unwrap(),
            ReclaimStep::Done { rows: 2 }
        );
    }
    assert!(range_empty(&store, begin, end).await);
    let (start, _) = layout.value_range(key);
    let (keep, _) = layout.value_version_range(key, codec.to_commit(updated));
    assert!(range_empty(&store, start, keep).await);
    let page = store
        .change_page(
            boundary,
            boundary,
            1024 * 1024,
            &mut ChangeCursor::default(),
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    let event = &page.events[0];
    assert_eq!(event.kv.value.as_ref(), b"latest");
    let prev = event.prev_kv.as_ref().unwrap();
    assert_eq!(prev.value.as_ref(), b"kept");
    assert_eq!((prev.create_revision, prev.mod_revision), (reborn, updated));
}

async fn wait_for_compact(store: &Mvcc, revision: i64) {
    timeout(Duration::from_secs(10), async {
        while store.cached_compact_revision() < revision {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("logical compact did not advance");
}

async fn pending_compact(
    store: &Mvcc,
    compactor: &Arc<Compactor>,
    revision: i64,
) -> tokio::task::JoinHandle<Result<i64, Error>> {
    let compactor = Arc::clone(compactor);
    let task = tokio::spawn(async move { compactor.compact(revision, true).await });
    wait_for_compact(store, revision).await;
    assert!(!task.is_finished());
    task
}

#[tokio::test]
async fn test_physical_compact_waiters() {
    let store = Arc::new(bootstrap_store(MvccConfig::default()).await);
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let compactor = Arc::new(Compactor::new(
        Arc::clone(&store),
        stop_rx.clone(),
        CompactorConfig {
            interval_ms: 300_000,
            concurrency: 2,
            max_batches_per_sec: 20,
        },
    ));
    let key = b"/registry/pods/wait";
    let first = cas_put(&store, key, 0, b"1", 0).await;
    let middle = cas_put(&store, key, first, b"2", 0).await;
    let last = cas_put(&store, key, middle, b"3", 0).await;
    let early = pending_compact(&store, &compactor, middle).await;
    let late = pending_compact(&store, &compactor, last).await;
    let (start, end) = store
        .cluster
        .layout
        .change_compact_range(store.cluster.codec.to_commit(last));
    assert!(!range_empty(&store, start.clone(), end.clone()).await);
    assert!(!early.is_finished() && !late.is_finished());

    let worker = tokio::spawn(run_compactor(compactor, stop_rx));
    for task in [early, late] {
        let rev = timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(rev >= last);
    }

    assert!(range_empty(&store, start, end).await);
    stop_tx.send_replace(true);
    timeout(Duration::from_secs(10), worker)
        .await
        .expect("compactor shutdown timed out")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn test_physical_compact_retention() {
    let store = Arc::new(
        bootstrap_store(MvccConfig {
            value_cache_bytes: 1,
            ..Default::default()
        })
        .await,
    );
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let compactor = Arc::new(Compactor::new(
        Arc::clone(&store),
        stop_rx.clone(),
        CompactorConfig::default(),
    ));
    let worker = tokio::spawn(run_compactor(Arc::clone(&compactor), stop_rx));

    let live_key = b"/registry/pods/default/live";
    let dead_key = b"/registry/pods/default/dead";
    let mut live_rev = cas_put(&store, live_key, 0, &vec![0x11u8; CHUNK_SIZE + 5], 0).await;
    let first_live_rev = live_rev;
    for idx in 1..=2 * Mvcc::COMPACT_BATCH {
        live_rev = cas_put(&store, live_key, live_rev, &[idx as u8; 32], 0).await;
    }
    let dead_create = cas_put(&store, dead_key, 0, b"bye", 0).await;
    let _dead_del = cas_del(&store, dead_key, dead_create).await;
    let r1_rev = cas_put(&store, live_key, live_rev, &vec![0x22u8; CHUNK_SIZE + 9], 0).await;
    live_rev = r1_rev;
    for idx in 48..56u8 {
        live_rev = cas_put(&store, live_key, live_rev, &[idx; 32], 0).await;
    }
    let after_rev = cas_put(&store, live_key, live_rev, b"final", 0).await;

    let (old_v_begin, old_v_end) = store
        .cluster
        .layout
        .value_version_range(live_key, store.cluster.codec.to_commit(first_live_rev));

    assert!(!range_empty(&store, old_v_begin.clone(), old_v_end.clone()).await);

    let header = timeout(Duration::from_secs(10), compactor.compact(after_rev, true))
        .await
        .unwrap()
        .unwrap();

    assert!(header >= after_rev);
    assert!(range_empty(&store, old_v_begin, old_v_end).await);

    let (r1_v_begin, r1_v_end) = store
        .cluster
        .layout
        .value_version_range(live_key, store.cluster.codec.to_commit(r1_rev));
    assert!(range_empty(&store, r1_v_begin, r1_v_end).await);

    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    assert!(
        tx.get(&store.cluster.layout.pack_latest_key(dead_key), true)
            .await
            .unwrap()
            .is_none()
    );

    let (c_begin, c_end) = store.cluster.layout.change_range();
    let changes = tx
        .get_range(
            &RangeOption {
                begin: foundationdb::KeySelector::first_greater_or_equal(c_begin.clone()),
                end: foundationdb::KeySelector::first_greater_or_equal(c_end.clone()),
                mode: StreamingMode::WantAll,
                ..RangeOption::default()
            },
            1,
            true,
        )
        .await
        .unwrap();
    assert_eq!(changes.len(), 1);
    assert!(!changes.more());
    let row = &changes[0];
    let (commit, _) = store.cluster.layout.unpack_change_key(row.key()).unwrap();
    assert_eq!(store.cluster.codec.to_revision(commit), after_rev);
    let record = ChangeRecord::decode(row.value(), row.key()).unwrap();
    assert_eq!(
        record,
        ChangeRecord {
            op: OP_PUT,
            key: Bytes::from_static(live_key),
            prev_commit: store.cluster.codec.to_commit(live_rev),
            value_len: 5,
            prev_value_len: 32
        }
    );
    let page = store
        .change_page(
            after_rev,
            after_rev,
            1024 * 1024,
            &mut ChangeCursor::default(),
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    let event = &page.events[0];
    assert_eq!(event.kind, EventType::Put);
    assert_eq!(event.kv.mod_revision, after_rev);
    let previous = event.prev_kv.as_ref().unwrap();
    assert_eq!(previous.mod_revision, live_rev);
    assert_eq!(previous.value.as_ref(), &[55; 32]);
    let live_res = store
        .range(RangeQuery::Point {
            key: Bytes::from_static(live_key),
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(live_res.kvs[0].value, Bytes::from_static(b"final"));
    assert_eq!(live_res.kvs, std::slice::from_ref(&event.kv));
    stop_tx.send_replace(true);
    timeout(Duration::from_secs(10), worker)
        .await
        .expect("compactor shutdown timed out")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn test_physical_compact_empty_log() {
    let store = Arc::new(bootstrap_store(MvccConfig::default()).await);
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let compactor = Arc::new(Compactor::new(
        Arc::clone(&store),
        stop_rx.clone(),
        CompactorConfig::default(),
    ));
    let worker = tokio::spawn(run_compactor(Arc::clone(&compactor), stop_rx));
    cas_put(&store, b"/registry/pods/drain", 0, b"v", 0).await;
    let (c_begin, c_end) = store.cluster.layout.change_range();
    assert!(!range_empty(&store, c_begin.clone(), c_end.clone()).await);
    let drain_last_rev = store.put_lease(now_ms() + 30_000).await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        compactor.compact(drain_last_rev, true),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(range_empty(&store, c_begin, c_end).await);

    let all_empty_rev = store.put_lease(now_ms() + 30_000).await.unwrap();
    let empty_header = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        compactor.compact(all_empty_rev, true),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(empty_header >= all_empty_rev);
    stop_tx.send_replace(true);
    timeout(Duration::from_secs(10), worker)
        .await
        .expect("compactor shutdown timed out")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn test_physical_compact_interrupted() {
    let store = Arc::new(bootstrap_store(MvccConfig::default()).await);
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let compactor = Arc::new(Compactor::new(
        Arc::clone(&store),
        stop_rx,
        CompactorConfig::default(),
    ));
    let stop_rev = store.put_lease(now_ms() + 30_000).await.unwrap();
    let wait_task = pending_compact(&store, &compactor, stop_rev).await;

    stop_tx.send_replace(true);
    let stop_res = tokio::time::timeout(std::time::Duration::from_secs(2), wait_task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(stop_res, Err(Error::LeadershipLost)));
}

#[tokio::test]
async fn test_lease_expiry_index() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let expiry = now_ms() - 1000;
    let id = store.put_lease(expiry).await.unwrap();
    cas_put(&store, b"/registry/events/a", 0, b"a", id).await;
    cas_put(&store, b"/registry/events/b", 0, b"b", id).await;
    assert_eq!(
        store.find_expired_leases(expiry - 1, 16).await.unwrap(),
        ExpiredLeases::NextExpiry(Some(expiry))
    );
    let expired = ExpiredLease::for_test(id, expiry);
    assert_eq!(
        store.find_expired_leases(expiry, 16).await.unwrap(),
        ExpiredLeases::Expired(vec![expired])
    );
    assert_eq!(
        store
            .revoke_lease_step(expired, 1, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Continue
    );
    let revoking = ExpiredLease::for_test(id, 0);
    assert_eq!(
        store.find_expired_leases(expiry, 16).await.unwrap(),
        ExpiredLeases::Expired(vec![revoking])
    );
    let rejected = b"/registry/events/revoking";
    let before = store.current_revision().await.unwrap();
    let result = store.cas_txn(create(rejected, id)).await;
    assert!(matches!(result, Err(Error::LeaseNotFound)));
    let layout = &store.cluster.layout;
    let commit = store.cluster.codec.to_commit(id);
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    for key in [
        layout.pack_latest_key(rejected),
        layout.pack_lease_attachment_key(commit, rejected),
        layout.pack_lease_expiry_key(expiry, commit),
    ] {
        assert!(tx.get(&key, true).await.unwrap().is_none());
    }
    let (begin, end) = layout.value_range(rejected);
    assert!(range_empty(&store, begin, end).await);
    let (begin, end) = layout.change_commit_range(
        store.cluster.codec.to_commit(before + 1),
        store
            .cluster
            .codec
            .to_commit(store.current_revision().await.unwrap()),
    );
    assert!(range_empty(&store, begin, end).await);

    for lease in [expired, revoking, expired] {
        assert_eq!(
            store
                .revoke_lease_step(lease, 16, 1024 * 1024)
                .await
                .unwrap(),
            RevokeStep::Done
        );
    }
    assert_eq!(
        store.find_expired_leases(expiry, 16).await.unwrap(),
        ExpiredLeases::NextExpiry(None)
    );
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    for key in [
        layout.pack_lease_record_key(commit),
        layout.pack_lease_expiry_key(0, commit),
        layout.pack_lease_expiry_key(expiry, commit),
    ] {
        assert!(tx.get(&key, true).await.unwrap().is_none());
    }
    let (begin, end) = layout.lease_attachment_range(commit);
    assert!(range_empty(&store, begin, end).await);
    let page = store
        .change_page(
            before + 1,
            store.current_revision().await.unwrap(),
            1024 * 1024,
            &mut ChangeCursor::default(),
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].kind, EventType::Delete);
    assert_eq!(page.events[0].kv.key.as_ref(), b"/registry/events/b");
}

#[tokio::test]
async fn test_lease_revoke_batch_boundaries() {
    let store = Arc::new(bootstrap_store(MvccConfig::default()).await);
    for count in [32usize, 33, 1000] {
        let expiry = now_ms() - 1000;
        let id = store.put_lease(expiry).await.unwrap();
        let expired = ExpiredLease::for_test(id, expiry);
        let keys: Vec<_> = (0..count)
            .map(|i| format!("/registry/events/{count}/k{i:04}\0").into_bytes())
            .collect();
        for group in keys.chunks(32) {
            futures::future::join_all(group.iter().map(|key| cas_put(&store, key, 0, b"v", id)))
                .await;
        }
        let before = store.current_revision().await.unwrap();
        let step = store
            .revoke_lease_step(expired, 1000, 1024 * 1024)
            .await
            .unwrap();
        let after = store.current_revision().await.unwrap();
        let (begin, end) = store
            .cluster
            .layout
            .lease_attachment_range(store.cluster.codec.to_commit(id));
        assert!(range_empty(&store, begin, end).await);
        let page = store
            .change_page(before + 1, after, 1024 * 1024, &mut ChangeCursor::default())
            .await
            .unwrap();
        assert_eq!(page.events.len(), count);
        let rev = page.events[0].kv.mod_revision;
        for (event, key) in page.events.iter().zip(keys) {
            assert_eq!(event.kind, EventType::Delete);
            assert_eq!(event.kv.key.as_ref(), key.as_slice());
            assert_eq!(event.kv.mod_revision, rev);
            assert_eq!(event.prev_kv.as_ref().unwrap().lease, id);
        }
        if step == RevokeStep::Continue {
            assert_eq!(
                store
                    .revoke_lease_step(expired, 1000, 1024 * 1024)
                    .await
                    .unwrap(),
                RevokeStep::Done
            );
        }
        assert_eq!(
            store.find_expired_leases(expiry, 16).await.unwrap(),
            ExpiredLeases::NextExpiry(None)
        );
    }
}

#[tokio::test]
async fn test_lease_revoke_page_budget() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let expiry = now_ms() - 1000;
    let id = store.put_lease(expiry).await.unwrap();
    let commit = store.cluster.codec.to_commit(id);
    let lease = ExpiredLease::for_test(id, expiry);
    let keys: Vec<_> = (0..70)
        .map(|i| format!("/registry/events/prefix/k{i:02}").into_bytes())
        .collect();
    for key in &keys {
        cas_put(&store, key, 0, b"v", id).await;
    }
    let mut processed = 0;
    for (limit, taken) in [(214, 1), (6881, 33), (7310, 67), (1024 * 1024, 70)] {
        let before = store.current_revision().await.unwrap();

        let step = store.revoke_lease_step(lease, 1000, limit).await.unwrap();

        assert_eq!(
            step,
            if taken == keys.len() {
                RevokeStep::Done
            } else {
                RevokeStep::Continue
            }
        );
        let after = store.current_revision().await.unwrap();
        let page = store
            .change_page(before + 1, after, 1024 * 1024, &mut ChangeCursor::default())
            .await
            .unwrap();
        assert_eq!(page.events.len(), taken - processed);
        let revision = page.events[0].kv.mod_revision;
        for (event, key) in page.events.iter().zip(&keys[processed..taken]) {
            assert_eq!(event.kind, EventType::Delete);
            assert_eq!(event.kv.key.as_ref(), key);
            assert_eq!(event.kv.mod_revision, revision);
            let previous = event.prev_kv.as_ref().unwrap();
            assert_eq!(previous.lease, id);
            assert_eq!(previous.value.as_ref(), b"v");
        }
        processed = taken;
        let (begin, end) = store.cluster.layout.lease_attachment_range(commit);
        let tx = store.cluster.db.tx(TxOp::Range).unwrap();
        let rows = tx
            .get_range(
                &RangeOption {
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), keys.len() - taken);
        for (row, key) in rows.iter().zip(&keys[taken..]) {
            assert_eq!(
                row.key(),
                store.cluster.layout.pack_lease_attachment_key(commit, key)
            );
        }
    }
}

#[tokio::test]
async fn test_lease_attachment_index_transition() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let expiry = now_ms() - 1000;
    let old = store.put_lease(expiry).await.unwrap();
    let new = store.put_lease(expiry).await.unwrap();
    let rebound = b"/registry/events/rebound";
    let free = b"/registry/events/free";
    let r1 = cas_put(&store, rebound, 0, b"old", old).await;
    let r2 = cas_put(&store, free, 0, b"old", old).await;
    let layout = &store.cluster.layout;
    let index =
        |id, key: &[u8]| layout.pack_lease_attachment_key(store.cluster.codec.to_commit(id), key);
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    assert!(tx.get(&index(old, rebound), true).await.unwrap().is_some());
    assert!(tx.get(&index(old, free), true).await.unwrap().is_some());

    cas_put(&store, rebound, r1, b"moved", new).await;
    let kept = cas_put(&store, free, r2, b"kept", 0).await;

    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    assert!(tx.get(&index(old, rebound), true).await.unwrap().is_none());
    assert!(tx.get(&index(old, free), true).await.unwrap().is_none());
    assert!(tx.get(&index(new, rebound), true).await.unwrap().is_some());
    for lease in [old, new] {
        assert_eq!(
            store
                .revoke_lease_step(ExpiredLease::for_test(lease, expiry), 16, 1024 * 1024)
                .await
                .unwrap(),
            RevokeStep::Done
        );
    }
    let result = store
        .range(RangeQuery::List {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/events/"),
                end: Bytes::from_static(b"/registry/events0"),
            },
            revision: 0,
            keys_only: false,
        })
        .await
        .unwrap();
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key.as_ref(), free);
    assert_eq!(result.kvs[0].mod_revision, kept);
    assert_eq!(result.kvs[0].lease, 0);
    assert_eq!(result.kvs[0].value.as_ref(), b"kept");
}

#[tokio::test]
async fn test_lease_rebind_conflict() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let expiry = now_ms() - 1000;
    let id = store.put_lease(expiry).await.unwrap();
    let replacement = store.put_lease(now_ms() + 60_000).await.unwrap();
    let key = b"/registry/events/rebind";
    let rev = cas_put(&store, key, 0, b"first", id).await;
    let tx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
    let mut txn = store.new_txn(&tx);
    let step = store
        .prepare_revoke_for_test(&mut txn, id, expiry, 1000, 1024 * 1024)
        .await
        .unwrap();
    assert!(matches!(step, WriteStep::Commit(RevokeStep::Done)));
    cas_put(&store, key, rev, b"next", replacement).await;
    assert_eq!(tx.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(
        store
            .revoke_lease_step(ExpiredLease::for_test(id, expiry), 1000, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    let result = store
        .range(RangeQuery::Point {
            key: Bytes::from_static(key),
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(result.kvs[0].lease, replacement);
    assert_eq!(result.kvs[0].value.as_ref(), b"next");
}

#[tokio::test]
async fn test_stale_lease_attachment_cleanup() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let expiry = now_ms() - 1000;
    let lease_id = store.put_lease(expiry).await.unwrap();
    let key = b"/registry/pods/default/rebound";
    cas_put(&store, key, 0, b"kept", 0).await;
    cas_put(&store, b"/registry/pods/default/a", 0, b"v", lease_id).await;
    cas_put(&store, b"/registry/pods/default/z", 0, b"v", lease_id).await;

    let tx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
    tx.set(
        &store
            .cluster
            .layout
            .pack_lease_attachment_key(store.cluster.codec.to_commit(lease_id), key),
        &[],
    );
    tx.commit().await.unwrap();

    let expired = ExpiredLease::for_test(lease_id, expiry);
    assert_eq!(
        store
            .revoke_lease_step(expired, 16, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Done
    );

    let (begin, end) = store
        .cluster
        .layout
        .lease_attachment_range(store.cluster.codec.to_commit(lease_id));
    assert!(range_empty(&store, begin, end).await);
    let res = store
        .range(RangeQuery::Point {
            key: Bytes::from_static(key),
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(res.kvs[0].value, Bytes::from_static(b"kept"));
}

#[tokio::test]
async fn test_single_slot_conflict_barrier() {
    let store = bootstrap_store(MvccConfig::default()).await;

    let target_key = b"/registry/pods/default/barrier";
    let target_slot = (fnv1a32(target_key) % u32::from(WRITE_BARRIER_SLOTS)) as u8;
    let other_key = (0..256u32)
        .map(|i| format!("/registry/pods/default/other-{i}").into_bytes())
        .find(|k| (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8 != target_slot)
        .expect("distinct barrier slot key");

    let delayed_tx = prepared_create(&store, target_key, 0).await;
    let unrelated_tx = prepared_create(&store, &other_key, 0).await;

    store
        .conflict_barrier_revision(1u64 << target_slot)
        .await
        .unwrap();
    let err = delayed_tx.commit().await.unwrap_err();
    assert_eq!(err.code(), NOT_COMMITTED);
    unrelated_tx.commit().await.unwrap();
}

#[tokio::test]
async fn test_inflight_attachment_after_revoke() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let expiry = now_ms() - 1000;
    let lease_id = store.put_lease(expiry).await.unwrap();
    let key = b"/registry/pods/default/attach-race";
    let lease_tx = prepared_create(&store, key, lease_id).await;
    let expired = ExpiredLease::for_test(lease_id, expiry);

    assert_eq!(
        store
            .revoke_lease_step(expired, 16, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Done
    );

    let lease_err = lease_tx.commit().await.unwrap_err();
    assert_eq!(lease_err.code(), NOT_COMMITTED);
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    assert!(
        tx.get(&store.cluster.layout.pack_latest_key(key), true)
            .await
            .unwrap()
            .is_none()
    );
    let (start, end) = store
        .cluster
        .layout
        .lease_attachment_range(store.cluster.codec.to_commit(lease_id));
    assert!(range_empty(&store, start, end).await);
}

#[tokio::test]
async fn test_multi_slot_revoke_barrier() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let rev_expiry = now_ms() - 1000;
    let rev_lease = store.put_lease(rev_expiry).await.unwrap();
    let mk1 = b"/registry/events/default/mslot-a";
    let ms1 = (fnv1a32(mk1) % u32::from(WRITE_BARRIER_SLOTS)) as u8;
    let mk2 = (0..256u32)
        .map(|i| format!("/registry/events/default/mslot-b-{i}").into_bytes())
        .find(|k| (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8 != ms1)
        .expect("second distinct barrier slot");
    let ms2 = (fnv1a32(&mk2) % u32::from(WRITE_BARRIER_SLOTS)) as u8;
    let mk_free = (0..256u32)
        .map(|i| format!("/registry/events/default/mslot-c-{i}").into_bytes())
        .find(|k| {
            let s = (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8;
            s != ms1 && s != ms2
        })
        .expect("third untouched barrier slot");

    cas_put(&store, mk1, 0, b"v1", rev_lease).await;
    cas_put(&store, &mk2, 0, b"v2", rev_lease).await;

    for single_slot in [ms1, ms2] {
        let rtx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
        let mut rmtxn = store.new_txn(&rtx);
        let step = store
            .prepare_revoke_for_test(&mut rmtxn, rev_lease, rev_expiry, 16, 1024 * 1024)
            .await
            .unwrap();
        assert!(matches!(step, WriteStep::Commit(RevokeStep::Done)));
        store
            .conflict_barrier_revision(1u64 << single_slot)
            .await
            .unwrap();
        assert_eq!(rtx.commit().await.unwrap_err().code(), NOT_COMMITTED);
    }

    let actual_mask = {
        let rtx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
        let mut rmtxn = store.new_txn(&rtx);
        let step = store
            .prepare_revoke_for_test(&mut rmtxn, rev_lease, rev_expiry, 16, 1024 * 1024)
            .await
            .unwrap();
        assert!(matches!(step, WriteStep::Commit(RevokeStep::Done)));
        rmtxn.barrier_slots()
    };
    assert_eq!(actual_mask, (1u64 << ms1) | (1u64 << ms2));

    let k_s1 = (0..256u32)
        .map(|i| format!("/registry/pods/default/probe1-{i}").into_bytes())
        .find(|k| (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8 == ms1)
        .unwrap();
    let k_s2 = (0..256u32)
        .map(|i| format!("/registry/pods/default/probe2-{i}").into_bytes())
        .find(|k| (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8 == ms2)
        .unwrap();
    let tx_s1 = prepared_create(&store, &k_s1, 0).await;
    let tx_s2 = prepared_create(&store, &k_s2, 0).await;
    let tx_free = prepared_create(&store, &mk_free, 0).await;

    store.conflict_barrier_revision(actual_mask).await.unwrap();
    assert_eq!(tx_s1.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(tx_s2.commit().await.unwrap_err().code(), NOT_COMMITTED);
    tx_free.commit().await.unwrap();
}

#[tokio::test]
async fn test_invalid_system_key_retryability() {
    let db = open_fdb();
    let err = db
        .read(TxOp::Range, TxBudget::Op, &(), |tx, _| {
            Box::pin(async move {
                let _ = tx.get(b"\xff\x01invalid", false).await?;
                Ok(())
            })
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Fdb(e) if !e.is_retryable()));
}

#[tokio::test]
async fn test_failed_range_read_metric() {
    let db = open_fdb();
    let recorder = RangeMetrics::default();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let tx = db.tx(TxOp::Range).unwrap();
    let bounds = RangeOption::from((b"\xff\x01".as_slice(), b"\xff\x02".as_slice()));
    assert!(tx.get_range(&bounds, 1, true).await.is_err());
    assert_eq!(recorder.range_reads.0.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn test_multichunk_range_metrics() {
    let store = bootstrap_store(MvccConfig {
        value_cache_bytes: CHUNK_SIZE,
        ..Default::default()
    })
    .await;
    let key = Bytes::from_static(b"/registry/pods/metrics");
    let expected = vec![1; CHUNK_SIZE + 1];
    let rev = cas_put(&store, &key, 0, &expected, 0).await;
    let recorder = RangeMetrics::default();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let read = store
        .range(RangeQuery::Point {
            key: key.clone(),
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(read.kvs.len(), 1);
    assert_eq!(read.kvs[0].value, expected);
    assert_eq!(read.kvs[0].mod_revision, rev);
    let reads = recorder.range_reads.0.load(Ordering::Relaxed);
    assert!(reads > 0);
    assert_eq!(recorder.cas_reads.0.load(Ordering::Relaxed), 0);
    let updated = cas_put(&store, &key, rev, b"updated", 0).await;
    assert_eq!(recorder.range_reads.0.load(Ordering::Relaxed), reads);
    assert!(recorder.cas_reads.0.load(Ordering::Relaxed) > 0);
    let result = store
        .range(RangeQuery::Point { key, revision: 0 })
        .await
        .unwrap();
    assert_eq!(result.kvs[0].value.as_ref(), b"updated");
    assert_eq!(result.kvs[0].mod_revision, updated);
}

#[tokio::test]
async fn test_range_page_read_budget() {
    let store = Arc::new(
        bootstrap_store(MvccConfig {
            scan_batch: 128,
            ..Default::default()
        })
        .await,
    );
    let pad = "p".repeat(2000);
    let key = |i| format!("/registry/pods/budget/{pad}/{i:04}");
    for start in (0..768).step_by(32) {
        join_all(
            (start..start + 32).map(async |i| cas_put(&store, key(i).as_bytes(), 0, b"v", 0).await),
        )
        .await;
    }
    let mut start = Bytes::from_static(b"/registry/pods/budget/");
    let mut revision = 0;
    let mut seen = 0;
    for limit in [391, 275, 102] {
        let recorder = RangeMetrics::default();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let page = store
            .range(RangeQuery::Page {
                span: KeySpan::Range {
                    start,
                    end: Bytes::from_static(b"/registry/pods/budget0"),
                },
                revision,
                limit,
                keys_only: true,
            })
            .await
            .unwrap();
        let fetched = recorder.range_keys.0.load(Ordering::Relaxed);
        drop(_guard);
        assert_eq!(page.count, 768 - seen);
        assert_eq!(page.kvs.len() as i64, limit);
        for kv in &page.kvs {
            assert_eq!(kv.key.as_ref(), key(seen).as_bytes());
            assert!(kv.value.is_empty());
            seen += 1;
        }
        assert_eq!(page.more, seen < 768);
        assert!(
            (limit as u64..=limit as u64 + 2).contains(&fetched),
            "limit={limit}, fetched={fetched}"
        );
        assert_eq!(recorder.snapshot().1, 0);
        if revision == 0 {
            revision = page.revision;
        }
        let mut next = page.kvs.last().unwrap().key.to_vec();
        next.push(0);
        start = next.into();
    }
    assert_eq!(seen, 768);
}

async fn scan_across_write(
    store: &Mvcc,
    query: RangeQuery,
    write: impl Future<Output = i64>,
) -> RangeResult {
    let recorder = RangeMetrics::default();
    let mut request = std::pin::pin!(store.range(query));
    let scan = std::future::poll_fn(|cx| {
        metrics::with_local_recorder(&recorder, || request.as_mut().poll(cx))
    });
    tokio::pin!(scan);
    tokio::time::pause();
    assert!(futures::poll!(&mut scan).is_pending());
    tokio::time::advance(super::SCAN_WINDOW).await;
    tokio::time::resume();
    timeout(
        Duration::from_secs(10),
        std::future::poll_fn(|cx| {
            assert!(
                scan.as_mut().poll(cx).is_pending(),
                "scan ended before crossing a window"
            );
            if recorder.snapshot().0 > 0 {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        }),
    )
    .await
    .expect("first window timed out");

    let completed_before_write = recorder.snapshot().0;
    let later = write.await;
    tokio::time::pause();
    tokio::time::advance(super::SCAN_WINDOW).await;
    tokio::time::resume();
    let result = timeout(Duration::from_secs(10), scan)
        .await
        .unwrap()
        .unwrap();

    let (windows, splits, subranges) = recorder.snapshot();
    assert!(
        windows >= completed_before_write + 2,
        "no new window after the concurrent write"
    );
    assert!(splits > 0 && subranges > splits);
    assert!(result.revision < later);
    result
}

async fn assert_multi_window_page(store: &Mvcc, span: KeySpan, expected: &[KeyValue]) {
    let lower = expected.iter().map(|kv| kv.mod_revision).max().unwrap();
    let tail = &expected[460];
    let query = RangeQuery::Page {
        span,
        revision: 0,
        limit: 501,
        keys_only: true,
    };

    let page = scan_across_write(store, query, cas_del(store, &tail.key, tail.mod_revision)).await;

    assert!(page.revision >= lower);
    assert_eq!(page.count, expected.len() as i64);
    assert!(page.more);
    assert_eq!(page.kvs.len(), 501);
    for (kv, old) in page.kvs.iter().zip(expected) {
        assert_eq!(
            kv,
            &KeyValue {
                value: Bytes::new(),
                ..old.clone()
            }
        );
    }
}

async fn assert_multi_window_list(store: &Mvcc, span: KeySpan, expected: &[KeyValue]) {
    let lower = expected.iter().map(|kv| kv.mod_revision).max().unwrap();
    let tail = expected.last().unwrap();
    let query = RangeQuery::List {
        span,
        revision: 0,
        keys_only: false,
    };
    let writes = async {
        let revision = cas_put(store, &tail.key, tail.mod_revision, b"late", 0).await;
        let key = &expected[expected.len() - 2];
        cas_del(store, &key.key, key.mod_revision).await;
        cas_put(store, &key.key, 0, b"reborn", 0).await;
        revision
    };

    let list = scan_across_write(store, query, writes).await;

    assert!(list.revision >= lower);
    assert!(!list.more);
    assert_eq!(list.count, expected.len() as i64);
    assert_eq!(list.kvs, expected);
}

#[tokio::test]
async fn test_range_snapshot_across_windows() {
    let store = Arc::new(
        bootstrap_store(MvccConfig {
            scan_batch: 16,
            scan_concurrency: 4,
            commit_cache_entries: 64,
            value_cache_bytes: 64 * 1024,
        })
        .await,
    );
    let total = 1400usize;
    let pad = "m".repeat(2000);
    let key_of = |i: usize| format!("/registry/pods/mw/{pad}/k{i:04}").into_bytes();
    let val_of = |i: usize, step: usize| {
        if (i + step).is_multiple_of(10) {
            let mut v = vec![(step % 251) as u8; 20 * 1024 + (i % 97)];
            v[0..8].copy_from_slice(&(step as u64).to_be_bytes());
            v
        } else {
            format!("v-{i:04}-{step}").into_bytes()
        }
    };

    let mut expected = Vec::new();
    for chunk_start in (0..total).step_by(32) {
        let chunk_end = (chunk_start + 32).min(total);
        expected.extend(
            join_all((chunk_start..chunk_end).map(async |i| {
                let key = key_of(i);
                let value = val_of(i, 0);
                let revision = cas_put(&store, &key, 0, &value, 0).await;
                KeyValue {
                    key: key.into(),
                    value: value.into(),
                    create_revision: revision,
                    mod_revision: revision,
                    version: 1,
                    lease: 0,
                }
            }))
            .await,
        );
    }
    let span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/mw/"),
        end: Bytes::from_static(b"/registry/pods/mw0"),
    };
    assert_multi_window_page(&store, span.clone(), &expected).await;
    let reborn = &mut expected[460];
    let rev = cas_put(&store, &reborn.key, 0, b"restored", 0).await;
    reborn.value = Bytes::from_static(b"restored");
    reborn.create_revision = rev;
    reborn.mod_revision = rev;
    assert_multi_window_list(&store, span, &expected).await;
}

async fn count_attachments(store: &Mvcc, id: i64, maximum: usize) -> usize {
    let (mut cursor, end) = store
        .cluster
        .layout
        .lease_attachment_range(store.cluster.codec.to_commit(id));
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    let mut count = 0;
    loop {
        let rows = tx
            .get_range(
                &RangeOption {
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((cursor.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await
            .unwrap();
        count += rows.len();
        assert!(count <= maximum);
        if !rows.more() {
            return count;
        }
        let key = rows.last().expect("empty attachment page").key();
        assert!(key >= cursor.as_slice());
        cursor = key.to_vec();
        cursor.push(0);
    }
}

async fn assert_revoke_tx_budget(store: &Mvcc, id: i64, expiry: i64, count: usize) {
    let expired = ExpiredLease::for_test(id, expiry);
    assert_eq!(count_attachments(store, id, count).await, count);
    let mut remaining = count;
    let mut steps = 0;
    timeout(Duration::from_secs(15), async {
        loop {
            let step = store
                .revoke_lease_step(expired, 1000, 4 * 1024 * 1024)
                .await
                .unwrap();
            let now = count_attachments(store, id, count).await;
            steps += 1;
            if step == RevokeStep::Done {
                assert_eq!(now, 0);
                break;
            }
            assert!(
                now > 0 && now < remaining,
                "{remaining} remaining before step {steps}, {now} after"
            );
            remaining = now;
        }
    })
    .await
    .expect("lease cleanup timed out");
    assert!(steps > 1);
    assert_eq!(
        store.find_expired_leases(expiry, 16).await.unwrap(),
        ExpiredLeases::NextExpiry(None)
    );
}

#[tokio::test]
async fn test_orphan_attachment_tx_budget() {
    let store = Arc::new(bootstrap_store(MvccConfig::default()).await);
    let lease_expire = now_ms() - 1000;
    let lease_id = store.put_lease(lease_expire).await.unwrap();
    let lease_commit = store.cluster.codec.to_commit(lease_id);

    let pad = "a".repeat(7800);
    let detach_count = 360usize;
    let mut keys = Vec::with_capacity(detach_count);
    for i in 0..detach_count {
        keys.push(format!("/registry/events/long/{i:04}-{pad}").into_bytes());
    }
    for chunk in keys.chunks(32) {
        let tx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
        for key in chunk {
            tx.set(
                &store
                    .cluster
                    .layout
                    .pack_lease_attachment_key(lease_commit, key),
                &[],
            );
        }
        tx.commit().await.unwrap();
    }

    assert_revoke_tx_budget(&store, lease_id, lease_expire, keys.len()).await;
    let (start, end) = store.cluster.layout.change_range();
    assert!(range_empty(&store, start, end).await);
}

#[tokio::test]
async fn test_lease_revoke_single_batch() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let multi_win_expire = now_ms() - 1000;
    let multi_win_lease = store.put_lease(multi_win_expire).await.unwrap();
    let multi_win_commit = store.cluster.codec.to_commit(multi_win_lease);
    for i in 0..48usize {
        let key = format!("/registry/events/mw/k{i:02}").into_bytes();
        cas_put(&store, &key, 0, b"small", multi_win_lease).await;
    }
    let multi_win_expired = ExpiredLease::for_test(multi_win_lease, multi_win_expire);
    assert_eq!(
        store
            .revoke_lease_step(multi_win_expired, 1000, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    let mw_attach = store
        .cluster
        .layout
        .lease_attachment_range(multi_win_commit);
    assert!(range_empty(&store, mw_attach.0, mw_attach.1).await);
    let mw_remaining = store
        .range(RangeQuery::Count {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/events/mw/"),
                end: Bytes::from_static(b"/registry/events/mw0"),
            },
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(mw_remaining.count, 0);
}

#[tokio::test]
async fn test_live_lease_tx_budget() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let pad = "a".repeat(7800);
    let live_long_expire = now_ms() - 1000;
    let live_long_lease = store.put_lease(live_long_expire).await.unwrap();
    let live_long_count = 80usize;
    let live_long_keys: Vec<Vec<u8>> = (0..live_long_count)
        .map(|i| format!("/registry/events/ll/{i:04}-{pad}").into_bytes())
        .collect();
    for chunk in live_long_keys.chunks(16) {
        join_all(
            chunk
                .iter()
                .map(|key| cas_put(&store, key, 0, b"live", live_long_lease)),
        )
        .await;
    }
    let before = store.current_revision().await.unwrap();

    assert_revoke_tx_budget(&store, live_long_lease, live_long_expire, live_long_count).await;

    let after = store.current_revision().await.unwrap();
    let mut start = before + 1;
    let mut events = Vec::new();
    let mut cursor = ChangeCursor::default();
    while start <= after {
        let page = store
            .change_page(start, after, 4 * 1024 * 1024, &mut cursor)
            .await
            .unwrap();
        assert!(!page.compacted && page.revision >= start);
        start = page.revision + 1;
        events.extend(page.events);
        assert!(events.len() <= live_long_count);
    }
    assert_eq!(events.len(), live_long_count);
    for (event, key) in events.iter().zip(live_long_keys) {
        assert_eq!(event.kind, EventType::Delete);
        assert_eq!(event.kv.key, key);
        assert_eq!(event.prev_kv.as_ref().unwrap().lease, live_long_lease);
    }
    assert!(events.first().unwrap().kv.mod_revision < events.last().unwrap().kv.mod_revision);
    let ll_remaining = store
        .range(RangeQuery::Count {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/events/ll/"),
                end: Bytes::from_static(b"/registry/events/ll0"),
            },
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(ll_remaining.count, 0);
}

async fn reclaim_until_budget(
    store: &Mvcc,
    start: &[u8],
    end: &[u8],
    total: usize,
) -> (usize, Vec<u8>) {
    let tx = store.cluster.db.tx(TxOp::CompactReclaim).unwrap();
    let mut cursor = start.to_vec();
    let mut reclaimed = 0;
    loop {
        let available = tx
            .get_range(
                &RangeOption {
                    mode: StreamingMode::WantAll,
                    limit: Some(Mvcc::COMPACT_BATCH),
                    ..RangeOption::from((cursor.as_slice(), end))
                },
                1,
                true,
            )
            .await
            .unwrap();
        let step = store
            .prepare_reclaim_for_test(&tx, &cursor, end)
            .await
            .unwrap();
        let ReclaimStep::More { rows, next_cursor } = step else {
            panic!("budget did not limit the reclaim transaction after {reclaimed} rows: {step:?}");
        };
        assert!(rows > 0 && rows <= available.len());
        assert!(cursor < next_cursor && next_cursor.as_slice() < end);
        assert!(available[rows - 1].key() < next_cursor.as_slice());
        reclaimed += rows;
        assert!(reclaimed < total);
        if rows < available.len() {
            assert!(next_cursor.as_slice() <= available[rows].key());
            tx.commit().await.unwrap();
            return (reclaimed, next_cursor);
        }
        cursor = next_cursor;
    }
}

#[tokio::test]
async fn test_reclaim_tx_budget() {
    let store = bootstrap_store(MvccConfig::default()).await;
    let pad = "c".repeat(7800);
    let compact_count = 96;
    let keys: Vec<_> = (0..compact_count)
        .map(|i| format!("/registry/events/long/{i:04}-{pad}").into_bytes())
        .collect();
    let reborn_count = 8usize;
    let mut last_rev = 0i64;
    for chunk in keys.chunks(16) {
        let revisions = join_all(chunk.iter().map(async |key| {
            let rev = cas_put(&store, key, 0, b"v", 0).await;
            cas_del(&store, key, rev).await
        }))
        .await;
        last_rev = last_rev.max(*revisions.iter().max().unwrap());
    }
    for key in &keys[..reborn_count] {
        let rev = cas_put(&store, key, 0, b"reborn", 0).await;
        last_rev = last_rev.max(rev);
    }
    let compact_rev = cas_put(&store, b"/registry/events/long/sentinel", 0, b"done", 0).await;
    assert!(compact_rev > last_rev);
    store.compact(compact_rev).await.unwrap();
    let expected_rows = 2 * compact_count + reborn_count;
    assert!(expected_rows < Mvcc::COMPACT_BATCH);
    let (start, end) = store
        .cluster
        .layout
        .change_compact_range(store.cluster.codec.to_commit(compact_rev));
    let (mut reclaimed, mut cursor) = timeout(
        Duration::from_secs(10),
        reclaim_until_budget(&store, &start, &end, expected_rows),
    )
    .await
    .unwrap();
    assert!(range_empty(&store, start.clone(), cursor.clone()).await);
    assert!(!range_empty(&store, cursor.clone(), end.clone()).await);
    timeout(Duration::from_secs(15), async {
        loop {
            match store.reclaim_step(&cursor, &end).await.unwrap() {
                ReclaimStep::Empty => panic!("no progress after {reclaimed} rows"),
                ReclaimStep::More { rows, next_cursor } => {
                    assert!(rows > 0 && rows < expected_rows - reclaimed);
                    assert!(cursor < next_cursor && next_cursor < end);
                    assert!(range_empty(&store, cursor, next_cursor.clone()).await);
                    reclaimed += rows;
                    cursor = next_cursor;
                }
                ReclaimStep::Done { rows } => {
                    assert!(reclaimed > 0 && rows > 0);
                    reclaimed += rows;
                    break;
                }
            }
        }
    })
    .await
    .expect("reclaim timed out");

    assert_eq!(reclaimed, expected_rows);
    assert!(range_empty(&store, start, end).await);
    for key in &keys[..reborn_count] {
        let res = store
            .range(RangeQuery::Point {
                key: Bytes::copy_from_slice(key),
                revision: 0,
            })
            .await
            .unwrap();
        assert_eq!(res.kvs.len(), 1);
        assert_eq!(res.kvs[0].value.as_ref(), b"reborn");
    }
    for key in &keys[reborn_count..compact_count] {
        let tx = store.cluster.db.tx(TxOp::Range).unwrap();
        assert!(
            tx.get(&store.cluster.layout.pack_latest_key(key), true)
                .await
                .unwrap()
                .is_none()
        );
        let (vb, ve) = store.cluster.layout.value_range(key);
        assert!(range_empty(&store, vb, ve).await);
    }
}

#[tokio::test]
async fn test_watch_version_read_budget() {
    let store = bootstrap_store(MvccConfig {
        value_cache_bytes: 1,
        ..Default::default()
    })
    .await;
    let key = b"/registry/pods/versions/hot";
    let span = KeySpan::Point(Bytes::from_static(key));
    let first = cas_put(&store, key, 0, b"", 0).await;
    let make_kv = |version, mod_revision, value| KeyValue {
        key: Bytes::from_static(key),
        create_revision: first,
        version,
        mod_revision,
        value,
        lease: 0,
    };
    let mut expected = vec![make_kv(1, first, Bytes::new())];
    let mut last = first;
    for i in 1..32u8 {
        let value = Bytes::from(vec![i; 4096]);
        last = cas_put(&store, key, last, &value, 0).await;
        expected.push(make_kv(i64::from(i) + 1, last, value));
    }
    let read = async |prev| {
        store
            .sync_change_page(
                first,
                last,
                &span,
                prev,
                1024 * 1024,
                &mut ChangeCursor::default(),
            )
            .await
            .unwrap()
    };
    let warm = read(false).await;
    assert_eq!(warm.events.len(), 32);
    let recorder = RangeMetrics::default();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let plain = read(false).await;
    let plain_gets = recorder.watch_gets.0.load(Ordering::Relaxed);
    let with_prev = read(true).await;
    let prev_gets = recorder.watch_gets.0.load(Ordering::Relaxed) - plain_gets;
    for (page, prev) in [(plain, false), (with_prev, true)] {
        assert_eq!(page.events.len(), expected.len());
        assert_eq!(page.revision, last);
        for (idx, event) in page.events.iter().enumerate() {
            assert_eq!(event.kind, EventType::Put);
            assert_eq!(event.kv, expected[idx]);
            let prior = if prev && idx > 0 {
                Some(&expected[idx - 1])
            } else {
                None
            };
            assert_eq!(event.prev_kv.as_ref(), prior);
        }
    }
    assert_eq!(recorder.watch_ranges.0.load(Ordering::Relaxed), 0);
    assert!(
        prev_gets <= plain_gets,
        "PrevKV required extra version reads"
    );
    for reads in [plain_gets, prev_gets] {
        assert!(
            (expected.len() as u64..=expected.len() as u64 + 2).contains(&reads),
            "unexpected watch point reads: {reads}"
        );
    }
}
