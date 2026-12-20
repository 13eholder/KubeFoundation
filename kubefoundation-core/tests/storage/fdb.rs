// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::task::Context;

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
    CasTxn, Compare, EventType, KeySpan, Mutation, RangeQuery, estimated_event_bytes,
};
use crate::commit::CommitTracker;
use crate::compactor::{Compactor, run_compactor};
use crate::config::{CompactorConfig, ElectionConfig, FdbConfig, MvccConfig, WatchConfig};
use crate::error::NOT_COMMITTED;
use crate::fdb::{Fdb, RangeOption, StreamingMode, TxBudget, TxOp, WritePolicy, WriteStep, start};
use crate::layout::{
    CHUNK_SIZE, LATEST_RECORD_LEN, LEADER_STATE_VACANT, LatestRecord, Layout, LeaderEpochRecord,
    Meta, ValueHeader, WRITE_BARRIER_SLOTS, encode_i64, encode_u64,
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
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let leadership = crate::election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        ElectionConfig::default(),
        stop_rx,
    )
    .await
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

#[tokio::test]
async fn test_corrupt_storage_data_loss() {
    let store = bootstrap_store(MvccConfig {
        scan_batch: 32,
        value_cache_bytes: CHUNK_SIZE,
        ..MvccConfig::default()
    })
    .await;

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

    let pad = "p".repeat(2000);
    let split_total = 1400usize;
    let store = std::sync::Arc::new(store);
    for chunk_start in (0..split_total).step_by(32) {
        let chunk_end = (chunk_start + 32).min(split_total);
        let mut tasks = Vec::with_capacity(chunk_end - chunk_start);
        for i in chunk_start..chunk_end {
            let store = std::sync::Arc::clone(&store);
            let key = format!("/registry/sdrift/{pad}/k{i:04}");
            tasks.push(tokio::spawn(async move {
                cas_put(&store, key.as_bytes(), 0, b"x", 0).await;
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    }
    let store = std::sync::Arc::try_unwrap(store).ok().unwrap();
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
    assert_eq!(range_tx_ok, 1);
    assert!(splits > 0 && subranges > splits);
    assert!(matches!(res, Err(Error::DataLoss(_))));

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

    let broken_cluster = random_cluster();
    let cfg_text = format!(
        "cluster_id = {broken_cluster}\n\
         [listen]\nclient = '127.0.0.1:12379'\n\
         [fdb]\ncluster_file = '{CLUSTER_FILE}'\n"
    );
    let broken_cfg = Config::load(&cfg_text).unwrap();
    let broken_session = ClusterSession::open(&broken_cfg).await.unwrap();
    let broken_layout = Layout::new(broken_cluster);
    let clear_tx = store.cluster.db.tx(TxOp::ClusterMeta).unwrap();
    clear_tx.clear(&broken_layout.pack_meta_key(Meta::CompactRevision));
    clear_tx.commit().await.unwrap();

    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    assert!(matches!(
        broken_session.campaign(stop_rx).await,
        Err(Error::DataLoss(_))
    ));
    let verify_tx = store.cluster.db.tx(TxOp::Range).unwrap();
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
async fn test_deposed_leader_background_reads() {
    let db = open_fdb();
    let cluster_id = random_cluster();
    let cluster = ClusterDb::open(db, cluster_id).await.unwrap();
    let election_cfg = ElectionConfig {
        lease_ms: 450,
        renew_interval_ms: 100,
        self_fence_ms: 300,
    };
    let (_stop1, stop_rx1) = tokio::sync::watch::channel(false);
    let lead1 = crate::election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        election_cfg,
        stop_rx1,
    )
    .await
    .unwrap()
    .unwrap();
    let (head1, compact1) = Mvcc::read_head(&cluster).await.unwrap();
    let store1 = Mvcc::open_leader(
        cluster.clone(),
        Arc::clone(&lead1.fence),
        MvccConfig::default(),
        Arc::new(CommitTracker::new(
            head1,
            WatchConfig::default().publish_buffer_bytes,
        )),
        compact1,
    );
    let r1 = cas_put(&store1, b"/registry/pods/default/fenced", 0, b"v1", 0).await;

    let (_stop2, stop_rx2) = tokio::sync::watch::channel(false);
    let lead2 = crate::election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        election_cfg,
        stop_rx2,
    )
    .await
    .unwrap()
    .unwrap();
    let (head2, compact2) = Mvcc::read_head(&cluster).await.unwrap();
    let store2 = Mvcc::open_leader(
        cluster,
        Arc::clone(&lead2.fence),
        MvccConfig::default(),
        Arc::new(CommitTracker::new(
            head2,
            WatchConfig::default().publish_buffer_bytes,
        )),
        compact2,
    );
    store2.compact(r1).await.unwrap();

    assert!(matches!(
        store1.compact_revision().await,
        Err(Error::LeadershipLost)
    ));
    assert_eq!(store1.cached_compact_revision(), 0);

    let store1_fresh_fence = Mvcc::open_leader(
        store1.cluster.clone(),
        Arc::new(crate::election::LeaderFence::new(
            lead1.fence.epoch(),
            [0u8; 16],
        )),
        MvccConfig::default(),
        Arc::new(CommitTracker::new(
            head1,
            WatchConfig::default().publish_buffer_bytes,
        )),
        0,
    );
    assert!(matches!(
        store1_fresh_fence.find_expired_leases(now_ms(), 16).await,
        Err(Error::LeadershipLost)
    ));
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

#[tokio::test]
async fn test_physical_compact_reclaims_fdb_bytes() {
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

    let c1_compactor = Arc::clone(&compactor);
    let c1_task = tokio::spawn(async move { c1_compactor.compact(r1_rev, true).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !range_empty(&store, old_v_begin.clone(), old_v_end.clone()).await {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert!(!c1_task.is_finished());

    let c2_compactor = Arc::clone(&compactor);
    let c2_task = tokio::spawn(async move { c2_compactor.compact(after_rev, true).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while store.cached_compact_revision() < after_rev {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!c1_task.is_finished());

    let header1 = tokio::time::timeout(std::time::Duration::from_secs(5), c1_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let header2 = tokio::time::timeout(std::time::Duration::from_secs(5), c2_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(header1 >= after_rev);
    assert!(header2 >= after_rev);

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
    assert!(changes.iter().all(|kv| {
        let (commit, _) = store.cluster.layout.unpack_change_key(kv.key()).unwrap();
        store.cluster.codec.to_revision(commit) >= after_rev
    }));

    let live_res = store
        .range(RangeQuery::Point {
            key: Bytes::from_static(live_key),
            revision: 0,
        })
        .await
        .unwrap();
    assert_eq!(live_res.kvs[0].value, Bytes::from_static(b"final"));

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

    worker.abort();
    let _ = worker.await;

    let stop_rev = store.put_lease(now_ms() + 30_000).await.unwrap();
    let wait_compactor = Arc::clone(&compactor);
    let wait_task = tokio::spawn(async move { wait_compactor.compact(stop_rev, true).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while store.cached_compact_revision() < stop_rev {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::task::yield_now().await;
    assert!(!wait_task.is_finished());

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
    for lease in [expired, revoking] {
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
}

#[tokio::test]
async fn test_lease_revoke_windows() {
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
async fn test_lease_revoke_processed_prefix() {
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
    let event_size = estimated_event_bytes(keys[0].len(), 0, Some(1));
    for (limit, taken) in [
        (event_size - 1, 1),
        (32 * event_size + 1, 33),
        (34 * event_size, 67),
    ] {
        assert_eq!(
            store.revoke_lease_step(lease, 1000, limit).await.unwrap(),
            RevokeStep::Continue
        );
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
    assert_eq!(
        store
            .revoke_lease_step(lease, 1000, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Done
    );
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
async fn test_stale_lease_attachment_preserved() {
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
    while matches!(
        store
            .revoke_lease_step(expired, 16, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Continue
    ) {}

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
async fn test_conflict_barrier_fencing() {
    let store = bootstrap_store(MvccConfig::default()).await;

    let target_key = b"/registry/pods/default/barrier";
    let target_slot = (fnv1a32(target_key) % u32::from(WRITE_BARRIER_SLOTS)) as u8;
    let other_key = (0..256u32)
        .map(|i| format!("/registry/pods/default/other-{i}").into_bytes())
        .find(|k| (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8 != target_slot)
        .expect("distinct barrier slot key");

    let delayed_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut mtxn = store.new_txn(&delayed_tx);
    let prepared = store
        .prepare_cas(
            &mut mtxn,
            &CasTxn {
                key: Bytes::from_static(target_key),
                compare: Compare::Mod(0),
                then: Mutation::Put {
                    value: Bytes::from_static(b"late"),
                    lease: 0,
                },
                get_on_failure: false,
            },
        )
        .await
        .unwrap();
    assert!(matches!(prepared, WriteStep::Commit(_)));

    let unrelated_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut unrelated_mtxn = store.new_txn(&unrelated_tx);
    let prepared_unrelated = store
        .prepare_cas(
            &mut unrelated_mtxn,
            &CasTxn {
                key: Bytes::from(other_key),
                compare: Compare::Mod(0),
                then: Mutation::Put {
                    value: Bytes::from_static(b"unblocked"),
                    lease: 0,
                },
                get_on_failure: false,
            },
        )
        .await
        .unwrap();
    assert!(matches!(prepared_unrelated, WriteStep::Commit(_)));

    store
        .conflict_barrier_revision(1u64 << target_slot)
        .await
        .unwrap();
    let err = delayed_tx.commit().await.unwrap_err();
    assert_eq!(err.code(), NOT_COMMITTED);
    unrelated_tx.commit().await.unwrap();

    let expiry = now_ms() - 1000;
    let lease_id = store.put_lease(expiry).await.unwrap();
    let lease_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut lease_mtxn = store.new_txn(&lease_tx);
    let prepared_lease = store
        .prepare_cas(
            &mut lease_mtxn,
            &CasTxn {
                key: Bytes::from_static(b"/registry/pods/default/attach-race"),
                compare: Compare::Mod(0),
                then: Mutation::Put {
                    value: Bytes::from_static(b"v"),
                    lease: lease_id,
                },
                get_on_failure: false,
            },
        )
        .await
        .unwrap();
    assert!(matches!(prepared_lease, WriteStep::Commit(_)));

    let expired = ExpiredLease::for_test(lease_id, expiry);
    while matches!(
        store
            .revoke_lease_step(expired, 16, 1024 * 1024)
            .await
            .unwrap(),
        RevokeStep::Continue
    ) {}

    let lease_err = lease_tx.commit().await.unwrap_err();
    assert_eq!(lease_err.code(), NOT_COMMITTED);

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

    let prep_put = |key: Bytes| {
        let store = &store;
        async move {
            let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
            let mut mtxn = store.new_txn(&tx);
            let step = store
                .prepare_cas(
                    &mut mtxn,
                    &CasTxn {
                        key,
                        compare: Compare::Mod(0),
                        then: Mutation::Put {
                            value: Bytes::from_static(b"x"),
                            lease: 0,
                        },
                        get_on_failure: false,
                    },
                )
                .await
                .unwrap();
            assert!(matches!(step, WriteStep::Commit(_)));
            tx
        }
    };
    let k_s1 = (0..256u32)
        .map(|i| format!("/registry/pods/default/probe1-{i}").into_bytes())
        .find(|k| (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8 == ms1)
        .unwrap();
    let k_s2 = (0..256u32)
        .map(|i| format!("/registry/pods/default/probe2-{i}").into_bytes())
        .find(|k| (fnv1a32(k) % u32::from(WRITE_BARRIER_SLOTS)) as u8 == ms2)
        .unwrap();
    let tx_s1 = prep_put(Bytes::from(k_s1)).await;
    let tx_s2 = prep_put(Bytes::from(k_s2)).await;
    let tx_free = prep_put(Bytes::from(mk_free)).await;

    store.conflict_barrier_revision(actual_mask).await.unwrap();
    assert_eq!(tx_s1.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(tx_s2.commit().await.unwrap_err().code(), NOT_COMMITTED);
    tx_free.commit().await.unwrap();
}

#[tokio::test]
async fn test_fdb_invalid_system_key_error() {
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
    let rev = cas_put(&store, &key, 0, &vec![1; CHUNK_SIZE + 1], 0).await;
    let recorder = RangeMetrics::default();
    let _guard = metrics::set_default_local_recorder(&recorder);
    store
        .range(RangeQuery::Point {
            key: key.clone(),
            revision: 0,
        })
        .await
        .unwrap();
    let reads = recorder.range_reads.0.load(Ordering::Relaxed);
    assert!(reads > 0);
    assert_eq!(recorder.cas_reads.0.load(Ordering::Relaxed), 0);
    cas_put(&store, &key, rev, b"updated", 0).await;
    assert_eq!(recorder.range_reads.0.load(Ordering::Relaxed), reads);
    assert!(recorder.cas_reads.0.load(Ordering::Relaxed) > 0);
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
        let mut writes = Vec::new();
        for i in start..start + 32 {
            let store = Arc::clone(&store);
            let key = key(i);
            writes.push(tokio::spawn(async move {
                cas_put(&store, key.as_bytes(), 0, b"v", 0).await
            }));
        }
        for task in writes {
            task.await.unwrap();
        }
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
        assert_eq!(page.count, 768 - seen);
        assert_eq!(page.kvs.len() as i64, limit);
        for kv in &page.kvs {
            assert_eq!(kv.key.as_ref(), key(seen).as_bytes());
            seen += 1;
        }
        assert_eq!(page.more, seen < 768);
        if page.more {
            assert_eq!(
                recorder.range_keys.0.load(Ordering::Relaxed),
                limit as u64 + 2
            );
            assert_eq!(recorder.snapshot().1, 0);
        }
        if revision == 0 {
            revision = page.revision;
        }
        start = crate::util::continue_key(&page.kvs.last().unwrap().key).into();
    }
}

#[tokio::test]
async fn test_range_multi_window_split() {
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

    let mut base: BTreeMap<Vec<u8>, (Vec<u8>, i64, i64, i64)> = BTreeMap::new();
    for chunk_start in (0..total).step_by(32) {
        let chunk_end = (chunk_start + 32).min(total);
        let mut tasks = Vec::with_capacity(chunk_end - chunk_start);
        for i in chunk_start..chunk_end {
            let store = Arc::clone(&store);
            let key = key_of(i);
            let val = val_of(i, 0);
            tasks.push(tokio::spawn(async move {
                let rev = cas_put(&store, &key, 0, &val, 0).await;
                (key, val, rev)
            }));
        }
        for task in tasks {
            let (key, val, rev) = task.await.unwrap();
            base.insert(key, (val, rev, rev, 1));
        }
    }

    let bounded = observe_range_metrics(store.range(RangeQuery::Page {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/pods/mw/"),
            end: Bytes::from_static(b"/registry/pods/mw0"),
        },
        revision: 0,
        limit: 501,
        keys_only: true,
    }));
    tokio::pin!(bounded);
    tokio::time::pause();
    assert!(futures::poll!(&mut bounded).is_pending());
    tokio::time::advance(super::SCAN_WINDOW).await;
    tokio::time::resume();
    let (page, (windows, splits, subranges)) = bounded.await;
    let page = page.unwrap();
    assert!(windows >= 2);
    assert!(splits > 0 && subranges > splits);
    assert_eq!(page.count, total as i64);
    assert!(page.more);
    assert_eq!(page.kvs.len(), 501);
    for (i, kv) in page.kvs.iter().enumerate() {
        assert_eq!(kv.key, key_of(i));
    }

    let stop = Arc::new(AtomicBool::new(false));
    let writes_done = Arc::new(AtomicUsize::new(0));
    let latest_rev = Arc::new(AtomicI64::new(0));
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
    let writer = {
        let store = Arc::clone(&store);
        let stop = Arc::clone(&stop);
        let writes_done = Arc::clone(&writes_done);
        let latest_rev = Arc::clone(&latest_rev);
        let keys: Vec<Vec<u8>> = (0..total).map(&key_of).collect();
        let mut live: BTreeMap<Vec<u8>, i64> = base.iter().map(|(k, v)| (k.clone(), v.2)).collect();
        tokio::spawn(async move {
            let mut ready_tx = Some(ready_tx);
            let mut log: Vec<(i64, Vec<u8>, Option<Vec<u8>>)> = Vec::new();
            let mut step = 1usize;
            while !stop.load(Ordering::Acquire) && step <= 1500 {
                let i = (step * 41) % total;
                let key = keys[i].clone();
                let rev = match live.get(&key).copied() {
                    Some(modr) if step.is_multiple_of(3) => {
                        let rev = cas_del(&store, &key, modr).await;
                        live.remove(&key);
                        log.push((rev, key, None));
                        rev
                    }
                    Some(modr) => {
                        let val = val_of(i, step);
                        let rev = cas_put(&store, &key, modr, &val, 0).await;
                        live.insert(key.clone(), rev);
                        log.push((rev, key, Some(val)));
                        rev
                    }
                    None => {
                        let val = val_of(i, step);
                        let rev = cas_put(&store, &key, 0, &val, 0).await;
                        live.insert(key.clone(), rev);
                        log.push((rev, key, Some(val)));
                        rev
                    }
                };
                latest_rev.fetch_max(rev, Ordering::Release);
                writes_done.fetch_add(1, Ordering::Release);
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

    let w_before = writes_done.load(Ordering::Acquire);
    let scan = observe_range_metrics(store.range(RangeQuery::List {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/pods/mw/"),
            end: Bytes::from_static(b"/registry/pods/mw0"),
        },
        revision: 0,
        keys_only: false,
    }));
    tokio::pin!(scan);
    tokio::time::pause();
    assert!(futures::poll!(&mut scan).is_pending());
    tokio::time::advance(super::SCAN_WINDOW).await;
    tokio::time::resume();
    let (res, (range_tx_ok, splits, subranges)) = scan.await;
    let res = res.unwrap();
    let w_after = writes_done.load(Ordering::Acquire);
    let rev_after = latest_rev.load(Ordering::Acquire);

    stop.store(true, Ordering::Release);
    let log = writer.await.unwrap();

    assert!(range_tx_ok >= 2);
    assert!(splits > 0 && subranges > splits);
    assert!(w_after > w_before);
    assert!(rev_after > res.revision);

    let mut expected = base;
    for (op_rev, key, val) in log.into_iter().filter(|(r, _, _)| *r <= res.revision) {
        match val {
            Some(val) => {
                let next = match expected.get(&key) {
                    Some((_, create, _, ver)) => (val, *create, op_rev, ver + 1),
                    None => (val, op_rev, op_rev, 1),
                };
                expected.insert(key, next);
            }
            None => {
                expected.remove(&key);
            }
        }
    }
    assert_eq!(res.kvs.len(), expected.len());
    for (kv, (key, (val, create, modr, ver))) in res.kvs.iter().zip(expected) {
        assert_eq!(kv.key.as_ref(), key.as_slice());
        assert_eq!(kv.value.as_ref(), val.as_slice());
        assert_eq!(kv.create_revision, create);
        assert_eq!(kv.mod_revision, modr);
        assert_eq!(kv.version, ver);
    }
}

#[tokio::test]
async fn test_long_key_background_tx_budget() {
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

    let expired = ExpiredLease::for_test(lease_id, lease_expire);
    let mut revoke_steps = 0usize;
    loop {
        revoke_steps += 1;
        match store
            .revoke_lease_step(expired, 1000, 1024 * 1024)
            .await
            .unwrap()
        {
            RevokeStep::Continue => {}
            RevokeStep::Done => break,
        }
    }
    assert!(revoke_steps >= 2);
    let attach_bounds = store.cluster.layout.lease_attachment_range(lease_commit);
    assert!(range_empty(&store, attach_bounds.0, attach_bounds.1).await);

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

    let live_long_expire = now_ms() - 1000;
    let live_long_lease = store.put_lease(live_long_expire).await.unwrap();
    let live_long_commit = store.cluster.codec.to_commit(live_long_lease);
    let live_long_count = 80usize;
    let live_long_keys: Vec<Vec<u8>> = (0..live_long_count)
        .map(|i| format!("/registry/events/ll/{i:04}-{pad}").into_bytes())
        .collect();
    for chunk in live_long_keys.chunks(16) {
        let mut tasks = Vec::with_capacity(chunk.len());
        for key in chunk {
            let store = Arc::clone(&store);
            let key = key.clone();
            tasks.push(tokio::spawn(async move {
                cas_put(&store, &key, 0, b"live", live_long_lease).await
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    }
    let live_long_expired = ExpiredLease::for_test(live_long_lease, live_long_expire);
    let mut live_revoke_steps = 0usize;
    loop {
        live_revoke_steps += 1;
        match store
            .revoke_lease_step(live_long_expired, 1000, 1024 * 1024)
            .await
            .unwrap()
        {
            RevokeStep::Continue => {}
            RevokeStep::Done => break,
        }
    }
    assert!(live_revoke_steps >= 2);
    let ll_attach = store
        .cluster
        .layout
        .lease_attachment_range(live_long_commit);
    assert!(range_empty(&store, ll_attach.0, ll_attach.1).await);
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

    let compact_count = 160usize;
    let reborn_count = 8usize;
    let mut last_rev = 0i64;
    for chunk in keys[..compact_count].chunks(16) {
        let mut tasks = Vec::with_capacity(chunk.len());
        for key in chunk {
            let store = Arc::clone(&store);
            let key = key.clone();
            tasks.push(tokio::spawn(async move {
                let put_rev = cas_put(&store, &key, 0, b"v", 0).await;
                cas_del(&store, &key, put_rev).await
            }));
        }
        for task in tasks {
            last_rev = last_rev.max(task.await.unwrap());
        }
    }
    for key in &keys[..reborn_count] {
        let rev = cas_put(&store, key, 0, b"reborn", 0).await;
        last_rev = last_rev.max(rev);
    }
    let compact_rev = cas_put(&store, b"/registry/events/long/sentinel", 0, b"done", 0).await;
    assert!(compact_rev > last_rev);
    store.compact(compact_rev).await.unwrap();
    let subranges = store.compact_subranges(compact_rev, false).await.unwrap();
    let (mut cursor, end) = subranges.into_iter().next().unwrap();
    let mut reclaim_steps = 0usize;
    let mut reclaimed_rows = 0usize;
    loop {
        reclaim_steps += 1;
        match store.reclaim_step(&cursor, &end).await.unwrap() {
            ReclaimStep::Empty => break,
            ReclaimStep::Done { rows } => {
                reclaimed_rows += rows;
                break;
            }
            ReclaimStep::More { rows, next_cursor } => {
                reclaimed_rows += rows;
                cursor = next_cursor;
            }
        }
    }
    assert!(reclaim_steps >= 2);
    assert!(reclaimed_rows >= compact_count * 2 + reborn_count);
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
async fn test_watch_version_reads() {
    let store = bootstrap_store(MvccConfig {
        value_cache_bytes: 1,
        ..Default::default()
    })
    .await;
    let key = b"/registry/pods/versions/hot";
    let span = KeySpan::Point(Bytes::from_static(key));
    let first = cas_put(&store, key, 0, b"", 0).await;
    let mut last = first;
    for i in 1..32 {
        last = cas_put(&store, key, last, &vec![i; 4096], 0).await;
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
    assert_eq!(plain.events.len(), 32);
    assert_eq!(with_prev.events.len(), 32);
    assert!(plain.events.iter().all(|event| event.prev_kv.is_none()));
    for (idx, event) in with_prev.events.iter().enumerate() {
        assert_eq!(event.kv, plain.events[idx].kv);
        assert_eq!(
            event.prev_kv.as_ref(),
            idx.checked_sub(1).map(|i| &plain.events[i].kv)
        );
    }
    assert_eq!(recorder.watch_ranges.0.load(Ordering::Relaxed), 0);
    assert!(plain_gets >= 32);
    assert_eq!(
        recorder.watch_gets.0.load(Ordering::Relaxed),
        2 * plain_gets
    );
}
