use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use foundationdb::Database;
use foundationdb::api::NetworkAutoStop;

pub(super) use super::range::{CollectWindowInput, ReadSnapshot, SnapshotSource, WindowStatus};
pub(super) use super::value::read_value;
use crate::backend::BackendConfig;
use crate::cluster_meta::ClusterDb;
use crate::command::{CasTxn, Compare, KeySpan, Mutation, RangeQuery};
use crate::config::{ElectionConfig, FdbConfig, LeaseConfig, MvccConfig, WatchConfig};
use crate::fdb::{Fdb, RangeOption, StreamingMode, TxBudget, WriteStep};
use crate::layout::LeaseRecord;
use crate::lessor::Lessor;
use crate::metrics::TxOp;
use crate::mvcc::Mvcc;
use crate::util::now_ms;
use crate::{Backend, Error};

pub(super) const CLUSTER_FILE: &str = "../var/fdb.cluster";

pub(super) fn random_cluster() -> u64 {
    let mut b = [0u8; 8];
    getrandom::fill(&mut b).expect("getrandom");
    u64::from_le_bytes(b) | 1 << 63
}

pub(super) fn fdb() -> Fdb {
    static NET: OnceLock<Arc<NetworkAutoStop>> = OnceLock::new();
    let net = NET
        .get_or_init(|| Arc::new(unsafe { foundationdb::boot() }))
        .clone();
    let db = Database::new(Some(CLUSTER_FILE))
        .expect("var/fdb.cluster unreachable; run scripts/start-fdb.sh");
    Fdb::new(db, net, FdbConfig::default().max_attempts)
}

pub(super) async fn bootstrap_store(db: Fdb, cluster_id: u64) -> Result<Mvcc, Error> {
    bootstrap_store_with_mvcc(db, cluster_id, MvccConfig::default()).await
}

pub(super) async fn open_mvcc_leader(
    cluster: ClusterDb,
    fence: Arc<crate::election::LeaderFence>,
    mvcc: MvccConfig,
) -> Result<Mvcc, Error> {
    let (head, compact) = Mvcc::read_head(&cluster).await?;
    let tracker = Arc::new(crate::commit::CommitTracker::new(
        head,
        WatchConfig::default().publish_buffer_bytes,
    ));
    Ok(Mvcc::open_leader(cluster, fence, mvcc, tracker, compact))
}

pub(super) async fn bootstrap_store_with_mvcc(
    db: Fdb,
    cluster_id: u64,
    mvcc: MvccConfig,
) -> Result<Mvcc, Error> {
    let cluster = ClusterDb::open(db, cluster_id).await?;
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let leadership = crate::election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        ElectionConfig::default(),
        stop_rx,
    )
    .await?
    .ok_or_else(|| Error::Internal("election canceled during bootstrap".into()))?;
    open_mvcc_leader(cluster, Arc::clone(&leadership.fence), mvcc).await
}

pub(super) async fn step_down_store(store: &Mvcc) -> Result<(), Error> {
    crate::election::step_down(
        &store.cluster.db,
        &store.cluster.layout,
        &store.fence,
        Duration::from_millis(ElectionConfig::default().step_down_timeout_ms),
    )
    .await
}

pub(super) async fn bootstrap_backend(db: Fdb, cluster_id: u64) -> Result<Backend, Error> {
    bootstrap_backend_with_watch(db, cluster_id, WatchConfig::default()).await
}

pub(super) async fn bootstrap_backend_with_watch(
    db: Fdb,
    cluster_id: u64,
    watch: WatchConfig,
) -> Result<Backend, Error> {
    let cluster = ClusterDb::open(db, cluster_id).await?;
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let election = ElectionConfig::default();
    let leadership =
        crate::election::campaign_until_leader(&cluster.db, &cluster.layout, election, stop_rx)
            .await?
            .ok_or_else(|| Error::Internal("election canceled during bootstrap".into()))?;
    Backend::open_leader(
        cluster,
        cluster_id,
        leadership,
        BackendConfig {
            election,
            watch,
            ..BackendConfig::default()
        },
    )
    .await
}

pub(super) fn new_lessor(store: Arc<Mvcc>) -> Arc<Lessor> {
    Arc::new(Lessor::new(store, LeaseConfig::default()))
}

pub(super) async fn new_store() -> Mvcc {
    bootstrap_store(fdb(), random_cluster())
        .await
        .expect("bootstrap")
}

pub(super) async fn shared_store(cluster_id: u64) -> Mvcc {
    bootstrap_store(fdb(), cluster_id).await.expect("bootstrap")
}

pub(super) fn put_txn(key: &[u8], value: &[u8], mod_rev: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Mod(mod_rev),
        then: Mutation::Put {
            value: Bytes::copy_from_slice(value),
            lease: 0,
        },
        get_on_failure: false,
    }
}

pub(super) fn delete_txn(key: &[u8], mod_rev: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Mod(mod_rev),
        then: Mutation::Delete,
        get_on_failure: false,
    }
}

pub(super) fn version_txn(key: &[u8], value: &[u8], version: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Version(version),
        then: Mutation::Put {
            value: Bytes::copy_from_slice(value),
            lease: 0,
        },
        get_on_failure: true,
    }
}

pub(super) fn point_query(key: &[u8]) -> RangeQuery {
    point_query_at(key, 0)
}

pub(super) fn point_query_at(key: &[u8], revision: i64) -> RangeQuery {
    RangeQuery::Point {
        key: Bytes::copy_from_slice(key),
        revision,
    }
}

pub(super) fn pods_span() -> KeySpan {
    KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/"),
        end: Bytes::from_static(b"/registry/pods0"),
    }
}

pub(super) fn pods_query(count_only: bool, limit: i64) -> RangeQuery {
    if count_only {
        RangeQuery::Count {
            span: pods_span(),
            revision: 0,
        }
    } else if limit == 0 {
        RangeQuery::List {
            span: pods_span(),
            revision: 0,
            keys_only: false,
        }
    } else {
        RangeQuery::Page {
            span: pods_span(),
            revision: 0,
            limit,
            keys_only: false,
        }
    }
}

pub(super) fn count_prefix_query(
    prefix: &'static [u8],
    end: &'static [u8],
    revision: i64,
) -> RangeQuery {
    RangeQuery::Count {
        span: KeySpan::Range {
            start: Bytes::from_static(prefix),
            end: Bytes::from_static(end),
        },
        revision,
    }
}

pub(super) fn leased_put(key: &[u8], value: &[u8], revision: i64, lease: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Mod(revision),
        then: Mutation::Put {
            value: Bytes::copy_from_slice(value),
            lease,
        },
        get_on_failure: false,
    }
}

pub(super) async fn lease_record(store: &Mvcc, id: i64) -> Option<LeaseRecord> {
    let key = store
        .cluster
        .layout
        .pack_lease_record_key(store.cluster.codec.versionstamp(id));
    store
        .cluster
        .db
        .tx(TxOp::TxnCas)
        .unwrap()
        .get(&key, true)
        .await
        .unwrap()
        .map(|raw| LeaseRecord::decode(&raw, &key).unwrap())
}

pub(super) async fn attachment_exists(store: &Mvcc, id: i64, key: &[u8]) -> bool {
    store
        .cluster
        .db
        .tx(TxOp::TxnCas)
        .unwrap()
        .get(
            &store
                .cluster
                .layout
                .pack_lease_attachment_key(store.cluster.codec.versionstamp(id), key),
            true,
        )
        .await
        .unwrap()
        .is_some()
}

pub(super) async fn await_expiry(record: LeaseRecord) {
    let remaining = record.expire_at_ms.saturating_sub(now_ms()).max(0) as u64;
    tokio::time::sleep(Duration::from_millis(remaining + 1)).await;
}

pub(super) async fn latest_exists(store: &Mvcc, key: &[u8]) -> bool {
    store
        .cluster
        .db
        .tx(TxOp::TxnCas)
        .unwrap()
        .get(&store.cluster.layout.pack_latest_key(key), true)
        .await
        .unwrap()
        .is_some()
}

pub(super) async fn value_version_exists(store: &Mvcc, key: &[u8], revision: i64) -> bool {
    let (begin, end) = store
        .cluster
        .layout
        .value_version_range(key, store.cluster.codec.versionstamp(revision));
    !store
        .cluster
        .db
        .tx(TxOp::TxnCas)
        .unwrap()
        .get_range(
            &RangeOption::from((begin.as_slice(), end.as_slice())),
            1,
            true,
        )
        .await
        .unwrap()
        .is_empty()
}

pub(super) async fn changes_before_count(store: &Mvcc, revision: i64) -> usize {
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let end_commit = store.cluster.codec.versionstamp(revision);
    let mut count = 0;
    for bucket in 0..crate::layout::CHANGE_BUCKETS as i64 {
        let (begin, end) = store
            .cluster
            .layout
            .change_bucket_compact_range(bucket, end_commit);
        count += tx
            .get_range(
                &RangeOption {
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await
            .unwrap()
            .len();
    }
    count
}

pub(super) async fn await_reclaimed(store: &Mvcc, revision: i64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while changes_before_count(store, revision).await > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

pub(super) async fn write_multi_put(store: &Mvcc, entries: &[(&[u8], &[u8])]) -> i64 {
    let items: Vec<(Bytes, Bytes)> = entries
        .iter()
        .map(|(k, v)| (Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)))
        .collect();
    store
        .write_events(TxOp::TxnCas, TxBudget::Op, &items, |mvcc, items, txn| {
            Box::pin(async move {
                let (rv, olds, prev_kvs) = {
                    let tx = txn.tx();
                    let (rv, ()) = futures::try_join!(
                        async { tx.get_read_version().await.map_err(Error::from) },
                        mvcc.fence_leader(tx),
                    )?;
                    let mut olds = Vec::with_capacity(items.len());
                    let mut prev_kvs = Vec::with_capacity(items.len());
                    for (key, _) in items {
                        let latest_raw = tx
                            .get(&mvcc.cluster.layout.pack_latest_key(key), false)
                            .await?;
                        let old = latest_raw
                            .as_deref()
                            .map(|raw| crate::layout::LatestRecord::decode(raw, key))
                            .transpose()?;
                        let prev_kv = match old.as_ref().filter(|r| !r.is_tombstone()) {
                            Some(record) => Some(mvcc.read_prev_kv(tx, key, record).await?),
                            None => None,
                        };
                        olds.push(old);
                        prev_kvs.push(prev_kv);
                    }
                    (rv, olds, prev_kvs)
                };
                txn.set_read_version(rv);
                for (((key, value), old), prev_kv) in items.iter().zip(olds).zip(prev_kvs) {
                    txn.put(key, value, 0, old.as_ref(), prev_kv)?;
                }
                Ok(WriteStep::Commit(()))
            })
        })
        .await
        .unwrap()
        .1
        .unwrap()
}

pub(super) fn keys_in_bucket(prefix: &str, target_bucket: i64, count: usize) -> Vec<Vec<u8>> {
    let mut keys = Vec::with_capacity(count);
    let mut idx = 0usize;
    while keys.len() < count {
        let candidate = format!("{prefix}{idx}").into_bytes();
        if crate::layout::change_bucket(&candidate) == target_bucket {
            keys.push(candidate);
        }
        idx += 1;
    }
    keys
}

#[path = "bootstrap.rs"]
mod bootstrap;
#[path = "compact.rs"]
mod compact;
#[path = "election.rs"]
mod election;
#[path = "fdb_tx.rs"]
mod fdb_tx;
use fdb_tx::{TxBytesReadRecorder, watch_recover_single_attempt_bytes};
#[path = "kv.rs"]
mod kv;
#[path = "lease.rs"]
mod lease;
#[path = "range.rs"]
mod range;
#[path = "watch.rs"]
mod watch_tests;
