use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use foundationdb::Database;
use foundationdb::api::NetworkAutoStop;
use kubefoundation_proto::etcdserverpb::compare::{CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::kv_server::Kv;
use kubefoundation_proto::etcdserverpb::lease_server::Lease;
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::{
    CompactionRequest, Compare as ProtoCompare, LeaseGrantRequest, PutRequest, RangeRequest,
    RequestOp, TxnRequest,
};
use tokio::join;
use tonic::{Code, Request};

use super::range::{AttemptInput, ReadSnapshot, TxAttemptStatus};
use super::value::read_value;
use crate::backend::BackendConfig;
use crate::cluster_meta::{self, ClusterDb};
use crate::command::{CasTxn, ChangePageLimit, Compare, KeySpan, Mutation, RangeQuery};
use crate::config::{
    CompactorConfig, ElectionConfig, FdbConfig, LeaseConfig, MvccConfig, WatchConfig,
};
use crate::error::NOT_COMMITTED;
use crate::fdb::{Fdb, RangeOption, StreamingMode, TxBudget, WritePolicy, WriteStep};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LEADER_STATE_ACTIVE, Layout, LeaderEpochRecord,
    LeaderHeartbeatRecord, LeaseRecord, Meta, OP_DELETE, OP_PUT, VALUE_HEADER_LEN, decode_i64,
    encode_i64, encode_u64,
};
use crate::lessor::{Lessor, run_reaper};
use crate::metrics::TxOp;
use crate::mvcc::{ExpiredLease, Mvcc, RevokeStep};
use crate::rev::CommitVersion;
use crate::service::HeaderCtx;
use crate::util::{continue_key, now_ms};
use crate::{Backend, Error, LeaseService, election};

const CLUSTER_FILE: &str = "../var/fdb.cluster";

fn random_cluster() -> u64 {
    let mut b = [0u8; 8];
    getrandom::fill(&mut b).expect("getrandom");
    u64::from_le_bytes(b) | 1 << 63
}

fn fdb() -> Fdb {
    static NET: OnceLock<Arc<NetworkAutoStop>> = OnceLock::new();
    let net = NET
        .get_or_init(|| Arc::new(unsafe { foundationdb::boot() }))
        .clone();
    let db = Database::new(Some(CLUSTER_FILE))
        .expect("var/fdb.cluster unreachable; run scripts/start-fdb.sh");
    Fdb::new(db, net, FdbConfig::default().max_attempts)
}

async fn bootstrap_store(db: Fdb, cluster_id: u64) -> Result<Mvcc, Error> {
    bootstrap_store_with_mvcc(db, cluster_id, MvccConfig::default()).await
}

async fn open_mvcc_leader(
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

async fn bootstrap_store_with_mvcc(
    db: Fdb,
    cluster_id: u64,
    mvcc: MvccConfig,
) -> Result<Mvcc, Error> {
    let cluster = ClusterDb::open(db, cluster_id).await?;
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let leadership = election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        ElectionConfig::default(),
        stop_rx,
    )
    .await?
    .ok_or_else(|| Error::Internal("election canceled during bootstrap".into()))?;
    open_mvcc_leader(cluster, Arc::clone(&leadership.fence), mvcc).await
}

async fn step_down_store(store: &Mvcc) -> Result<(), Error> {
    election::step_down(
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
        election::campaign_until_leader(&cluster.db, &cluster.layout, election, stop_rx)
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

fn new_lessor(store: Arc<Mvcc>) -> Arc<Lessor> {
    Arc::new(Lessor::new(store, LeaseConfig::default()))
}

async fn new_store() -> Mvcc {
    bootstrap_store(fdb(), random_cluster())
        .await
        .expect("bootstrap")
}

async fn shared_store(cluster_id: u64) -> Mvcc {
    bootstrap_store(fdb(), cluster_id).await.expect("bootstrap")
}

fn put_txn(key: &[u8], value: &[u8], mod_rev: i64) -> CasTxn {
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

fn delete_txn(key: &[u8], mod_rev: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Mod(mod_rev),
        then: Mutation::Delete,
        get_on_failure: false,
    }
}

fn version_txn(key: &[u8], value: &[u8], version: i64) -> CasTxn {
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

fn point_query(key: &[u8]) -> RangeQuery {
    RangeQuery {
        span: KeySpan::Point(Bytes::copy_from_slice(key)),
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
}

fn pods_query(count_only: bool, limit: i64) -> RangeQuery {
    RangeQuery {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/pods/"),
            end: Bytes::from_static(b"/registry/pods0"),
        },
        revision: 0,
        limit,
        keys_only: false,
        count_only,
    }
}

#[tokio::test]
async fn test_bootstrap_concurrent() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    let (a, b, c) = join!(
        cluster_meta::ensure_cluster_meta(&db, &layout),
        cluster_meta::ensure_cluster_meta(&db, &layout),
        cluster_meta::ensure_cluster_meta(&db, &layout)
    );
    let bases = [a, b, c].map(|result| result.expect("ensure cluster meta"));
    assert_eq!(bases[0], bases[1]);
    assert_eq!(bases[1], bases[2]);
}

#[tokio::test]
async fn test_bootstrap_member_seq() {
    let cluster_id = random_cluster();
    let first = shared_store(cluster_id).await;
    assert_eq!(first.fence.epoch(), 1);
    step_down_store(&first).await.unwrap();
    let second = shared_store(cluster_id).await;
    assert_eq!(second.fence.epoch(), 2);
    assert_eq!(first.cluster.codec.base, second.cluster.codec.base);
}

#[tokio::test]
async fn test_bootstrap_schema_mismatch() {
    let cluster_id = random_cluster();
    let store = shared_store(cluster_id).await;
    let tx = store.cluster.db.tx(TxOp::TxnCas).expect("transaction");
    tx.set(
        &store.cluster.layout.pack_meta_key(Meta::Schema),
        &encode_u64(12),
    );
    tx.commit().await.expect("schema overwrite");
    let error = bootstrap_store(fdb(), cluster_id)
        .await
        .err()
        .expect("schema mismatch must fail");
    assert!(matches!(error, Error::Internal(_)));
}

#[tokio::test]
async fn test_cluster_isolation() {
    let a = new_store().await;
    let b = new_store().await;
    let key = b"/registry/pods/isolated";
    assert!(a.cas_txn(put_txn(key, b"v", 0)).await.unwrap().succeeded);
    assert_eq!(b.range(point_query(key)).await.unwrap().count, 0);
}

#[tokio::test]
async fn test_fresh_store() {
    let store = new_store().await;
    let empty = store
        .range(point_query(b"/registry/pods/none"))
        .await
        .unwrap();
    assert_eq!(empty.count, 0);
    let head = store.compact(1).await.unwrap();
    assert!(head >= empty.revision);
}

#[tokio::test]
async fn test_kv_roundtrip() {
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

fn count_prefix_query(prefix: &'static [u8], end: &'static [u8], revision: i64) -> RangeQuery {
    RangeQuery {
        span: KeySpan::Range {
            start: Bytes::from_static(prefix),
            end: Bytes::from_static(end),
        },
        revision,
        limit: 0,
        keys_only: false,
        count_only: true,
    }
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
    let mut query = pods_query(false, 7);
    let current = store.range(query.clone()).await.unwrap();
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
    query.revision = current.revision;
    let historical = store.range(query.clone()).await.unwrap();
    assert_eq!(historical.count, current.count);
    assert!(historical.more);
    assert_eq!(historical.kvs, current.kvs);
    query.keys_only = true;
    let keys = store.range(query).await.unwrap();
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
    let mut keys_query = pods_query(false, 0);
    keys_query.keys_only = true;
    let keys = store.range(keys_query).await.unwrap();
    assert_eq!(keys.count, expected.len() as i64);
    assert_eq!(keys.kvs.len(), expected.len());
    assert!(!keys.more);
    for (kv, (key, _, _)) in keys.kvs.iter().zip(&expected) {
        assert_eq!(&kv.key, key);
        assert!(kv.value.is_empty());
    }
    let count = store.range(pods_query(true, 1)).await.unwrap();
    assert_eq!(count.count, expected.len() as i64);
    assert!(count.kvs.is_empty());
    assert!(!count.more);
    let mut collected = vec![];
    let mut revision = 0;
    let mut remaining = 1001i64;
    let mut cursor = Bytes::from_static(b"/registry/pods/");
    loop {
        let mut page = pods_query(false, 500);
        page.span = KeySpan::Range {
            start: cursor,
            end: Bytes::from_static(b"/registry/pods0"),
        };
        page.revision = revision;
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
    let header = tx
        .get(&store.cluster.layout.pack_value_key(key, cv, 0), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.len(), VALUE_HEADER_LEN);
    let first = tx
        .get(&store.cluster.layout.pack_value_key(key, cv, 1), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.len(), CHUNK_SIZE);
    let last = tx
        .get(&store.cluster.layout.pack_value_key(key, cv, 9), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(last.len(), 3);
    assert!(
        tx.get(&store.cluster.layout.pack_value_key(key, cv, 10), false)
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
async fn test_two_instances() {
    let cluster_id = random_cluster();
    let s1 = shared_store(cluster_id).await;
    let key = b"/registry/pods/shared";
    s1.cas_txn(put_txn(key, b"from-1", 0)).await.unwrap();
    step_down_store(&s1).await.unwrap();
    let s2 = shared_store(cluster_id).await;
    let got = s2.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::from_static(b"from-1"));
    let rev = got.kvs[0].mod_revision;
    let out = s2.cas_txn(put_txn(key, b"from-2", rev)).await.unwrap();
    assert!(out.succeeded);
    let got = s1.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::from_static(b"from-2"));
}

#[tokio::test]
async fn test_fdb_read_error() {
    let store = new_store().await;
    let error = store
        .cluster
        .db
        .read(TxOp::Range, TxBudget::Op, &(), |tx, ()| {
            Box::pin(async move { tx.get(b"\xff\x01invalid", false).await.map_err(Error::from) })
        })
        .await
        .err()
        .expect("invalid FDB key must fail");
    assert!(matches!(error, Error::Fdb(e) if e.code() == 2004));
}

struct TxOutcomeRecorder(Arc<Mutex<Vec<(String, String)>>>);

struct TxDurationHistogram {
    op: String,
    outcome: String,
    events: Arc<Mutex<Vec<(String, String)>>>,
}

impl metrics::HistogramFn for TxDurationHistogram {
    fn record(&self, _value: f64) {
        self.events
            .lock()
            .unwrap()
            .push((self.op.clone(), self.outcome.clone()));
    }
}

impl metrics::Recorder for TxOutcomeRecorder {
    fn describe_counter(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn register_counter(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Counter {
        metrics::Counter::noop()
    }

    fn register_gauge(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        if key.name() != "kubefoundation_tx_duration_seconds" {
            return metrics::Histogram::noop();
        }
        let op = key
            .labels()
            .find(|l| l.key() == "op")
            .map_or("", |l| l.value())
            .to_string();
        let outcome = key
            .labels()
            .find(|l| l.key() == "outcome")
            .map_or("", |l| l.value())
            .to_string();
        metrics::Histogram::from_arc(Arc::new(TxDurationHistogram {
            op,
            outcome,
            events: Arc::clone(&self.0),
        }))
    }
}

type TxReadSamples = Arc<Mutex<Vec<(String, &'static str, u64)>>>;

struct TxBytesReadRecorder(TxReadSamples);

struct TxBytesHistogram {
    op: String,
    kind: &'static str,
    samples: TxReadSamples,
}

impl metrics::HistogramFn for TxBytesHistogram {
    fn record(&self, value: f64) {
        self.samples
            .lock()
            .unwrap()
            .push((self.op.clone(), self.kind, value as u64));
    }
}

impl metrics::Recorder for TxBytesReadRecorder {
    fn describe_counter(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn register_counter(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Counter {
        metrics::Counter::noop()
    }

    fn register_gauge(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        let kind = match key.name() {
            "kubefoundation_tx_bytes_read" => "bytes",
            "kubefoundation_tx_attempts" => "attempts",
            _ => return metrics::Histogram::noop(),
        };
        let op = key
            .labels()
            .find(|l| l.key() == "op")
            .map_or("", |l| l.value())
            .to_string();
        metrics::Histogram::from_arc(Arc::new(TxBytesHistogram {
            op,
            kind,
            samples: Arc::clone(&self.0),
        }))
    }
}

fn watch_recover_single_attempt_bytes(samples: &TxReadSamples) -> Option<u64> {
    let guard = samples.lock().unwrap();
    let mut bytes = None;
    let mut attempts = None;
    for (op, kind, val) in guard.iter() {
        if op != "watch_recover" {
            continue;
        }
        match *kind {
            "bytes" => bytes = Some(bytes.unwrap_or(0) + *val),
            "attempts" => attempts = Some(attempts.unwrap_or(0) + *val),
            _ => {}
        }
    }
    (attempts == Some(1)).then_some(bytes?)
}

#[tokio::test]
async fn test_at_most_once_retry_and_timeout() {
    let store = new_store().await;
    let key = b"/registry/pods/at-most-once";
    let base_head = store.commit_tracker().latest_buffered_rev().unwrap_or(0);

    let attempt = std::sync::atomic::AtomicUsize::new(0);
    let retry_deadline = tokio::time::Instant::now() + Duration::from_millis(800);
    let ctx = (key.as_slice(), &attempt);
    let (committed_val, committed_rev) = store
        .write_events(
            TxOp::TxnCas,
            TxBudget::Deadline(retry_deadline),
            &ctx,
            |mvcc, &(key_ref, attempt), txn| {
                Box::pin(async move {
                    let cur = attempt.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    let latest_key = mvcc.cluster.layout.pack_latest_key(key_ref);
                    let (rv, _) = futures::try_join!(
                        async { txn.tx().get_read_version().await.map_err(Error::from) },
                        async { txn.tx().get(&latest_key, false).await.map_err(Error::from) },
                    )?;
                    if cur == 1 {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        let blocker = mvcc.cluster.db.tx(TxOp::TxnCas).unwrap();
                        blocker.add_write_conflict(&latest_key).unwrap();
                        blocker.commit().await.unwrap();
                    } else {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    txn.set_read_version(rv);
                    txn.put(
                        &Bytes::copy_from_slice(key_ref),
                        &Bytes::from_static(b"v1"),
                        0,
                        None,
                    )?;
                    Ok(WriteStep::Commit(cur))
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(committed_val, 2);
    let head_after_commit = committed_rev.unwrap();
    assert!(head_after_commit > base_head);
    assert_eq!(
        store.commit_tracker().latest_buffered_rev(),
        Some(head_after_commit)
    );

    let past = tokio::time::Instant::now() - Duration::from_secs(1);
    let err = store
        .cluster
        .db
        .write(
            TxOp::TxnCas,
            WritePolicy::AtMostOnce,
            TxBudget::Deadline(past),
            &(),
            |_, ()| Box::pin(async { Ok(WriteStep::Done(())) }),
        )
        .await
        .expect_err("expired deadline must fail");
    assert!(matches!(err, Error::Timeout));

    let expired_key = b"/registry/pods/at-most-once-expired";
    let near = tokio::time::Instant::now() + Duration::from_millis(50);
    let err = store
        .write_events(
            TxOp::TxnCas,
            TxBudget::Deadline(near),
            expired_key.as_slice(),
            |_, key_ref, txn| {
                Box::pin(async move {
                    let rv = txn.tx().get_read_version().await?;
                    txn.set_read_version(rv);
                    txn.put(
                        &Bytes::copy_from_slice(key_ref),
                        &Bytes::from_static(b"never"),
                        0,
                        None,
                    )?;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    Ok(WriteStep::Commit(()))
                })
            },
        )
        .await
        .expect_err("expired AtMostOnce write must timeout");
    assert!(matches!(err, Error::Timeout));
    assert_eq!(
        store.range(point_query(expired_key)).await.unwrap().count,
        0
    );
    assert_eq!(
        store.commit_tracker().latest_buffered_rev(),
        Some(head_after_commit)
    );

    let done_expired = store
        .write_events(
            TxOp::TxnCas,
            TxBudget::Deadline(tokio::time::Instant::now() + Duration::from_millis(40)),
            &(),
            |_, (), _| {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Ok(WriteStep::Done(()))
                })
            },
        )
        .await
        .expect_err("expired WriteStep::Done must timeout");
    assert!(matches!(done_expired, Error::Timeout));

    let events = Arc::new(Mutex::new(Vec::new()));
    let recorder = TxOutcomeRecorder(Arc::clone(&events));
    let _guard = metrics::set_default_local_recorder(&recorder);

    let near = tokio::time::Instant::now() + Duration::from_millis(40);
    let err = store
        .cluster
        .db
        .write_stamped(
            TxOp::TxnCas,
            WritePolicy::AtMostOnce,
            TxBudget::Deadline(near),
            &(&store, expired_key.as_slice()),
            |tx, &(mvcc, key_ref)| {
                Box::pin(async move {
                    let mut mtxn = mvcc.new_txn(tx);
                    mtxn.put(
                        &Bytes::copy_from_slice(key_ref),
                        &Bytes::from_static(b"never"),
                        0,
                        None,
                    )?;
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Ok(WriteStep::Commit(()))
                })
            },
        )
        .await
        .err()
        .expect("expired write_stamped must timeout");
    assert!(matches!(err, Error::Timeout));
    assert_eq!(
        store.range(point_query(expired_key)).await.unwrap().count,
        0
    );

    let cancel_fut = store.cluster.db.write(
        TxOp::ElectionStepDown,
        WritePolicy::ReplaySafe,
        TxBudget::Deadline(tokio::time::Instant::now() + Duration::from_secs(1)),
        &(),
        |_, ()| {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(WriteStep::Done(()))
            })
        },
    );
    let _ = tokio::time::timeout(Duration::from_millis(20), cancel_fut).await;

    let emitted = events.lock().unwrap().clone();
    assert!(emitted.contains(&("txn_cas".to_string(), "timeout".to_string())));
    assert!(emitted.contains(&("election_step_down".to_string(), "cancelled".to_string())));

    let miss_out = store.cas_txn(put_txn(key, b"v2", 999_999)).await.unwrap();
    assert!(!miss_out.succeeded);
    assert_eq!(
        store.commit_tracker().latest_buffered_rev(),
        Some(head_after_commit)
    );
}

#[tokio::test]
async fn test_idempotent_campaign_and_orphan_reclaim() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();

    let cfg = ElectionConfig::default();
    let owner_a = [2u8; 16];
    let owner_b = [3u8; 16];

    let won = election::try_campaign(&db, &layout, cfg, owner_a, 0, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(won.fence.epoch(), 1);
    assert_eq!(won.fence.owner(), owner_a);

    let replayed = election::try_campaign(&db, &layout, cfg, owner_a, 0, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replayed.fence.epoch(), 1);
    assert_eq!(replayed.fence.owner(), owner_a);

    let preempted = election::try_campaign(&db, &layout, cfg, owner_b, 0, 0)
        .await
        .unwrap();
    assert!(preempted.is_none());

    let mut observed = None;
    let mut last_progress = tokio::time::Instant::now();
    let outcome = election::observe_and_watch(
        &db,
        &layout,
        cfg,
        owner_a,
        &mut observed,
        &mut last_progress,
    )
    .await
    .unwrap();
    let (prev_epoch, prev_seq) = match outcome {
        election::ObserveOutcome::Campaign {
            prev_epoch,
            prev_seq,
        } => (prev_epoch, prev_seq),
        election::ObserveOutcome::Wait { .. } => {
            panic!("orphaned own active epoch must trigger immediate reclaim")
        }
    };
    assert_eq!(prev_epoch, 1);
    assert_eq!(prev_seq, 1);

    let reclaimed = election::try_campaign(&db, &layout, cfg, owner_a, prev_epoch, prev_seq)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reclaimed.fence.epoch(), 2);
    assert_eq!(reclaimed.fence.owner(), owner_a);

    let mut other_observed = None;
    let mut other_progress = tokio::time::Instant::now();
    let other_outcome = election::observe_and_watch(
        &db,
        &layout,
        cfg,
        owner_b,
        &mut other_observed,
        &mut other_progress,
    )
    .await
    .unwrap();
    assert!(matches!(
        other_outcome,
        election::ObserveOutcome::Wait { .. }
    ));
    assert_eq!(other_observed, Some((2, 1)));
}

#[tokio::test]
async fn test_cold_cache_delete_hydrate_budget() {
    let store = new_store().await;
    let payload = vec![b'p'; 4096];
    let mut revs = Vec::new();
    for i in 0..4usize {
        let key = format!("/registry/pods/cold-del-{i}");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), &payload, 0))
            .await
            .unwrap()
            .revision;
        revs.push((key, rev));
    }

    let tracker = store.commit_tracker();
    while let crate::commit::CommitAction::Publish { batches } =
        tracker.poll_action(1024 * 1024, 0, Duration::ZERO, Duration::from_millis(50))
    {
        tracker.finish_drain(batches.last().unwrap().revision);
    }

    for (key, rev) in &revs {
        store
            .cas_txn(delete_txn(key.as_bytes(), *rev))
            .await
            .unwrap();
    }

    let mut drained_turns = 0usize;
    while let crate::commit::CommitAction::Publish { batches } =
        tracker.poll_action(6 * 1024, 0, Duration::ZERO, Duration::from_millis(50))
    {
        assert_eq!(batches.len(), 1);
        assert!(batches[0].bytes > 4096);
        tracker.finish_drain(batches[0].revision);
        drained_turns += 1;
    }
    assert_eq!(drained_turns, 4);
}

#[tokio::test]
async fn test_recover_dirty_single_barrier_and_stop() {
    let cluster_id = random_cluster();
    let cluster = ClusterDb::open(fdb(), cluster_id).await.unwrap();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let leadership = election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        ElectionConfig::default(),
        stop_rx.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
    let watch_cfg = WatchConfig {
        page_bytes: 256,
        bucket_page: 4,
        publish_batch_ms: 0,
        ..WatchConfig::default()
    };
    let tracker = Arc::new(crate::commit::CommitTracker::new(
        initial_head,
        watch_cfg.publish_buffer_bytes,
    ));
    let store = Arc::new(Mvcc::open_leader(
        cluster,
        Arc::clone(&leadership.fence),
        MvccConfig::default(),
        Arc::clone(&tracker),
        compact,
    ));
    let watcher = Arc::new(crate::watcher::Watcher::new(
        Arc::clone(&store),
        Arc::clone(&tracker),
        initial_head,
        stop_rx,
        watch_cfg,
    ));

    let (session, mut receiver) = watcher.stream_with_capacity(64).split();
    session
        .create(crate::command::WatchCreate {
            filter: crate::command::WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/recover-barrier-")),
                prev_kv: false,
            },
            start_revision: initial_head + 1,
            progress_notify: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        receiver.recv().await.unwrap().unwrap(),
        crate::watcher::StreamMsg::Created { .. }
    ));

    let payload = vec![b'v'; 300];
    let mut expected_revs = Vec::new();
    for i in 0..24usize {
        let key = format!("/registry/pods/recover-barrier-{i:02}");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), &payload, 0))
            .await
            .unwrap()
            .revision;
        expected_revs.push(rev);
    }

    let g_unknown = tracker.register_inflight(initial_head + 1);
    drop(g_unknown);
    assert_eq!(
        tracker.dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );

    let events = Arc::new(Mutex::new(Vec::new()));
    let recorder = TxOutcomeRecorder(Arc::clone(&events));
    let _rec_guard = metrics::set_default_local_recorder(&recorder);

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));

    let mut received_revs = Vec::new();
    let crate::watcher::StreamMsg::Event {
        events: first_events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected first recovered event page");
    };
    received_revs.extend(first_events.into_iter().map(|e| e.kv.mod_revision));
    assert_eq!(tracker.dirty_reason(), None);
    let g_mid = tracker.register_inflight(*expected_revs.last().unwrap() + 1);
    drop(g_mid);

    let mid_rev = store
        .cas_txn(put_txn(b"/registry/pods/recover-barrier-mid", &payload, 0))
        .await
        .unwrap()
        .revision;
    expected_revs.push(mid_rev);

    while received_revs.len() < expected_revs.len() {
        if let crate::watcher::StreamMsg::Event {
            events: page_events,
            ..
        } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            received_revs.extend(page_events.into_iter().map(|e| e.kv.mod_revision));
        }
    }
    assert_eq!(received_revs, expected_revs);
    let wait_start = tokio::time::Instant::now();
    loop {
        let barriers = events
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, outcome)| op == "watch_barrier" && outcome == "ok")
            .count();
        if barriers >= 2 && tracker.dirty_reason().is_none() {
            break;
        }
        assert!(wait_start.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (barrier_count, recover_count) = {
        let emitted = events.lock().unwrap();
        let barriers = emitted
            .iter()
            .filter(|(op, outcome)| op == "watch_barrier" && outcome == "ok")
            .count();
        let recovers = emitted
            .iter()
            .filter(|(op, outcome)| op == "watch_recover" && outcome == "ok")
            .count();
        (barriers, recovers)
    };
    assert_eq!(barrier_count, 2);
    assert!(recover_count >= 10);

    stop_tx.send_replace(true);
    tokio::time::timeout(Duration::from_secs(2), publisher)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let stop_cluster_id = random_cluster();
    let stop_cluster = ClusterDb::open(fdb(), stop_cluster_id).await.unwrap();
    let (stop_tx2, stop_rx2) = tokio::sync::watch::channel(false);
    let stop_leadership = election::campaign_until_leader(
        &stop_cluster.db,
        &stop_cluster.layout,
        ElectionConfig::default(),
        stop_rx2.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let (stop_head, stop_compact) = Mvcc::read_head(&stop_cluster).await.unwrap();
    let tracker2 = Arc::new(crate::commit::CommitTracker::new(
        stop_head,
        watch_cfg.publish_buffer_bytes,
    ));
    let store2 = Arc::new(Mvcc::open_leader(
        stop_cluster,
        Arc::clone(&stop_leadership.fence),
        MvccConfig::default(),
        Arc::clone(&tracker2),
        stop_compact,
    ));
    let watcher2 = Arc::new(crate::watcher::Watcher::new(
        Arc::clone(&store2),
        Arc::clone(&tracker2),
        stop_head,
        stop_rx2,
        watch_cfg,
    ));

    let (session2, mut receiver2) = watcher2.stream_with_capacity(64).split();
    session2
        .create(crate::command::WatchCreate {
            filter: crate::command::WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/recover-stop-")),
                prev_kv: false,
            },
            start_revision: stop_head + 1,
            progress_notify: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        receiver2.recv().await.unwrap().unwrap(),
        crate::watcher::StreamMsg::Created { .. }
    ));

    for i in 0..24usize {
        let key = format!("/registry/pods/recover-stop-{i:02}");
        store2
            .cas_txn(put_txn(key.as_bytes(), &payload, 0))
            .await
            .unwrap();
    }
    let g_stop = tracker2.register_inflight(stop_head + 1);
    drop(g_stop);
    assert_eq!(
        tracker2.dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );

    let publisher2 = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher2)));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), receiver2.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        crate::watcher::StreamMsg::Event { .. }
    ));
    assert_eq!(tracker2.dirty_reason(), None);
    stop_tx2.send_replace(true);
    tokio::time::timeout(Duration::from_secs(2), publisher2)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

fn leased_put(key: &[u8], value: &[u8], revision: i64, lease: i64) -> CasTxn {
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

async fn lease_record(store: &Mvcc, id: i64) -> Option<LeaseRecord> {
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

async fn attachment_exists(store: &Mvcc, id: i64, key: &[u8]) -> bool {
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

async fn await_expiry(record: LeaseRecord) {
    let remaining = record.expire_at_ms.saturating_sub(now_ms()).max(0) as u64;
    tokio::time::sleep(Duration::from_millis(remaining + 1)).await;
}

#[tokio::test]
async fn test_lease_grant() {
    let cluster_id = random_cluster();
    let store = Arc::new(shared_store(cluster_id).await);
    let lessor = new_lessor(Arc::clone(&store));
    let epoch = store.fence.epoch();
    let service = LeaseService::new(Arc::clone(&lessor), HeaderCtx::new(cluster_id, epoch));
    let response = service
        .lease_grant(Request::new(LeaseGrantRequest { ttl: -1, id: 0 }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.ttl, 5);
    assert!(response.id > 0);
    let header = response.header.unwrap();
    assert_eq!(header.revision, response.id);
    assert_eq!(header.cluster_id, cluster_id);
    assert_eq!(header.member_id, epoch);
    let record = lease_record(&store, response.id).await.unwrap();
    assert_eq!(record.ttl_secs, 5);
    assert!(!record.revoking);
    assert_eq!(
        store.find_expired_leases(now_ms(), 16).await.unwrap(),
        crate::mvcc::ExpiredLeases::NextExpiry(Some(record.expire_at_ms))
    );
    assert_eq!(
        store
            .find_expired_leases(record.expire_at_ms, 16)
            .await
            .unwrap(),
        crate::mvcc::ExpiredLeases::Expired(vec![ExpiredLease::for_test(
            response.id,
            record.expire_at_ms,
        )])
    );
    assert_eq!(store.range(pods_query(true, 1)).await.unwrap().count, 0);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    assert!(
        tx.get_range(
            &RangeOption::from(store.cluster.layout.change_range()),
            1,
            true
        )
        .await
        .unwrap()
        .is_empty()
    );
    for (ttl, id, code) in [
        (5, 1, Code::Unimplemented),
        (9_000_000_001, 0, Code::OutOfRange),
        (i64::MAX, 0, Code::OutOfRange),
    ] {
        assert_eq!(
            service
                .lease_grant(Request::new(LeaseGrantRequest { ttl, id }))
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    let (a, b) = join!(lessor.grant(30), lessor.grant(30));
    let (a, b) = (a.unwrap().0, b.unwrap().0);
    assert_ne!(a, b);
    assert!(lease_record(&store, a).await.is_some());
    assert!(lease_record(&store, b).await.is_some());
    assert_eq!(lessor.grant(9_000_000_000).await.unwrap().1, 9_000_000_000);
}

#[tokio::test]
async fn test_lease_attachment() {
    let store = Arc::new(new_store().await);
    let lessor = new_lessor(Arc::clone(&store));
    let a = lessor.grant(60).await.unwrap().0;
    let b = lessor.grant(60).await.unwrap().0;
    let key = b"/registry/pods/leased";
    let original = lease_record(&store, a).await.unwrap();
    let first = store.cas_txn(leased_put(key, b"v1", 0, a)).await.unwrap();
    assert!(attachment_exists(&store, a, key).await);
    let second = store
        .cas_txn(leased_put(key, b"v2", first.revision, a))
        .await
        .unwrap();
    assert_eq!(lease_record(&store, a).await.unwrap(), original);
    let mismatch_bad_lease = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..leased_put(key, b"never", 0, -1)
        })
        .await
        .unwrap();
    assert!(!mismatch_bad_lease.succeeded);
    assert_eq!(mismatch_bad_lease.kv.unwrap().lease, a);
    assert!(matches!(
        store
            .cas_txn(leased_put(key, b"never", second.revision, -1))
            .await,
        Err(Error::LeaseNotFound)
    ));
    let failed = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..put_txn(key, b"never", 0)
        })
        .await
        .unwrap();
    assert!(!failed.succeeded);
    assert_eq!(failed.kv.unwrap().lease, a);
    let third = store
        .cas_txn(leased_put(key, b"v3", second.revision, b))
        .await
        .unwrap();
    assert!(!attachment_exists(&store, a, key).await);
    assert!(attachment_exists(&store, b, key).await);
    let current = store.range(point_query(key)).await.unwrap();
    assert_eq!(current.kvs[0].lease, b);
    let historical = store
        .range(RangeQuery {
            revision: first.revision,
            keys_only: true,
            ..point_query(key)
        })
        .await
        .unwrap();
    assert_eq!(historical.kvs[0].lease, a);
    assert!(historical.kvs[0].value.is_empty());
    let detached = store
        .cas_txn(leased_put(key, b"v4", third.revision, 0))
        .await
        .unwrap();
    assert!(!attachment_exists(&store, b, key).await);
    assert_eq!(store.range(point_query(key)).await.unwrap().kvs[0].lease, 0);
    for id in [-1, 1] {
        assert!(matches!(
            store
                .cas_txn(leased_put(key, b"bad", detached.revision, id))
                .await,
            Err(Error::LeaseNotFound)
        ));
    }
    let attached = store
        .cas_txn(leased_put(key, b"v5", detached.revision, a))
        .await
        .unwrap();
    store
        .cas_txn(delete_txn(key, attached.revision))
        .await
        .unwrap();
    assert!(!attachment_exists(&store, a, key).await);
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 0);
}

#[tokio::test]
async fn test_lease_expiry_conflicts() {
    let store = Arc::new(new_store().await);
    let lessor = new_lessor(Arc::clone(&store));
    let id = lessor.grant(5).await.unwrap().0;
    let replacement = lessor.grant(60).await.unwrap().0;
    let a = b"/registry/pods/a";
    let b = b"/registry/pods/b";
    let c = b"/registry/pods/c";
    let ra = store.cas_txn(leased_put(a, b"old-a", 0, id)).await.unwrap();
    let rb = store.cas_txn(leased_put(b, b"old-b", 0, id)).await.unwrap();
    let rc = store.cas_txn(leased_put(c, b"old-c", 0, id)).await.unwrap();

    let ra2 = store
        .cas_txn(leased_put(a, b"new-a", ra.revision, replacement))
        .await
        .unwrap();
    store.cas_txn(delete_txn(b, rb.revision)).await.unwrap();
    store.cas_txn(put_txn(b, b"reborn", 0)).await.unwrap();

    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let reaper = tokio::spawn(run_reaper(Arc::clone(&lessor), stop_rx));
    tokio::time::timeout(Duration::from_secs(10), async {
        while lease_record(&store, id).await.is_some() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    drop(_stop_tx);
    reaper.await.unwrap().unwrap();

    let stale = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..leased_put(a, b"late", ra.revision, id)
        })
        .await
        .unwrap();
    assert!(!stale.succeeded);
    assert_eq!(stale.kv.unwrap().lease, replacement);
    assert!(matches!(
        store
            .cas_txn(leased_put(a, b"late", ra2.revision, id))
            .await,
        Err(Error::LeaseNotFound)
    ));
    assert_eq!(
        store.range(point_query(a)).await.unwrap().kvs[0].lease,
        replacement
    );
    assert_eq!(
        store.range(point_query(b)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        b"reborn"
    );
    assert_eq!(store.range(point_query(c)).await.unwrap().count, 0);
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 2);
    let history = store
        .range(RangeQuery {
            revision: rc.revision,
            ..point_query(c)
        })
        .await
        .unwrap();
    assert_eq!(history.kvs[0].lease, id);
    assert_eq!(history.kvs[0].value.as_ref(), b"old-c");
}

#[tokio::test]
async fn test_backend_restart() {
    let cluster_id = random_cluster();
    let mut backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let store = Arc::clone(&backend.mvcc);
    let granted = backend
        .lease_service()
        .lease_grant(Request::new(LeaseGrantRequest { ttl: 5, id: 0 }))
        .await
        .unwrap()
        .into_inner();
    let key = b"/registry/pods/restart";
    backend
        .mvcc
        .cas_txn(leased_put(key, b"survives-stop", 0, granted.id))
        .await
        .unwrap();
    let record = lease_record(&store, granted.id).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), backend.wait())
            .await
            .is_err()
    );
    backend.shutdown().await.unwrap();
    await_expiry(record).await;
    assert_eq!(store.range(point_query(key)).await.unwrap().count, 1);
    let backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while lease_record(&store, granted.id).await.is_some() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let current = backend
        .kv_service()
        .range(Request::new(RangeRequest {
            key: Bytes::copy_from_slice(key),
            ..RangeRequest::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.count, 0);
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_lessor_shared_lease() {
    use futures::{StreamExt, TryStreamExt, stream};

    let cluster_id = random_cluster();
    let store = Arc::new(shared_store(cluster_id).await);
    let expire = now_ms() + 5000;
    let id = store.put_lease(5, expire).await.unwrap();
    let record = lease_record(&store, id).await.unwrap();
    stream::iter(0..1000)
        .map(|index| {
            let store = &store;
            async move {
                let key = format!("/registry/pods/shared-{index:04}");
                store.cas_txn(leased_put(key.as_bytes(), b"v", 0, id)).await
            }
        })
        .buffered(8)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let empty = store.put_lease(5, now_ms() + 5000).await.unwrap();
    let small = store.put_lease(5, now_ms() + 5000).await.unwrap();
    store
        .cas_txn(leased_put(b"/registry/pods/small", b"v", 0, small))
        .await
        .unwrap();
    await_expiry(record).await;
    step_down_store(&store).await.unwrap();
    let started = std::time::Instant::now();
    let backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while lease_record(&store, id).await.is_some()
            || lease_record(&store, empty).await.is_some()
            || lease_record(&store, small).await.is_some()
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    eprintln!("1000-key shared lease reclaimed in {:?}", started.elapsed());
    assert_eq!(store.range(pods_query(true, 1)).await.unwrap().count, 0);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    assert!(
        tx.get_range(
            &RangeOption::from(store.cluster.layout.lease_record_range()),
            1,
            true
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert!(
        tx.get_range(
            &RangeOption::from(store.cluster.layout.lease_expiry_range()),
            1,
            true
        )
        .await
        .unwrap()
        .is_empty()
    );
    let (mut begin, end) = store.cluster.layout.change_range();
    let mut puts = std::collections::BTreeMap::new();
    let mut deletes = std::collections::BTreeMap::new();
    loop {
        let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
        let rows = tx
            .get_range(
                &RangeOption {
                    limit: Some(256),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await
            .unwrap();
        for row in rows.iter() {
            let (change, _): (ChangeRecord, _) = bincode::serde::decode_from_slice(
                row.value(),
                bincode::config::standard().with_fixed_int_encoding(),
            )
            .unwrap();
            if change.op == OP_PUT {
                assert!(puts.insert(change.key, ()).is_none());
            } else {
                assert_eq!(change.op, OP_DELETE);
                assert!(deletes.insert(change.key, change.prev_commit).is_none());
            }
        }
        if !rows.more() {
            break;
        }
        begin = continue_key(rows.last().unwrap().key()).to_vec();
    }
    assert_eq!(puts.len(), 1001);
    assert_eq!(deletes.len(), 1001);
    for (key, previous) in deletes {
        assert!(puts.contains_key(&key));
        let value = store
            .range(RangeQuery {
                revision: store.cluster.codec.to_revision(previous),
                ..point_query(&key)
            })
            .await
            .unwrap();
        assert_eq!(value.kvs[0].value.as_ref(), b"v");
        assert!(value.kvs[0].lease == id || value.kvs[0].lease == small);
    }
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_maintenance_status_after_shutdown() {
    use kubefoundation_proto::etcdserverpb::StatusRequest;
    use kubefoundation_proto::etcdserverpb::maintenance_server::Maintenance;

    let cluster = random_cluster();
    let backend = bootstrap_backend(fdb(), cluster).await.unwrap();
    let service = backend.maintenance_service();
    let before = service
        .status(Request::new(StatusRequest {}))
        .await
        .unwrap()
        .into_inner();
    backend.shutdown().await.unwrap();

    let store = shared_store(cluster).await;
    let written = store
        .cas_txn(put_txn(b"/status/after-stop", b"available", 0))
        .await
        .unwrap();
    let after = service
        .status(Request::new(StatusRequest {}))
        .await
        .unwrap()
        .into_inner();
    let header = after.header.unwrap();
    assert_eq!(header.cluster_id, cluster);
    assert!(header.revision >= written.revision);
    assert!(header.revision > before.header.unwrap().revision);
}

async fn latest_exists(store: &Mvcc, key: &[u8]) -> bool {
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

async fn value_version_exists(store: &Mvcc, key: &[u8], revision: i64) -> bool {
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

async fn changes_before_count(store: &Mvcc, revision: i64) -> usize {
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

async fn await_reclaimed(store: &Mvcc, revision: i64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while changes_before_count(store, revision).await > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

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
        .range(RangeQuery {
            revision: r_b2,
            ..pods_query(false, 0)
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
            .range(RangeQuery {
                revision: r_b2 - 1,
                ..point_query(k_multi)
            })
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
    let query = pods_query(false, 2);
    let page = store
        .read_tx_for_test(
            &tx,
            AttemptInput {
                query: &query,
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
                query: &query,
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
async fn test_election_concurrent() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();
    let cfg = ElectionConfig::default();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let mut h1 = tokio::spawn({
        let db = db.clone();
        let layout = layout.clone();
        let stop = stop_rx.clone();
        async move { election::campaign_until_leader(&db, &layout, cfg, stop).await }
    });
    let mut h2 = tokio::spawn({
        let db = db.clone();
        let layout = layout.clone();
        let stop = stop_rx.clone();
        async move { election::campaign_until_leader(&db, &layout, cfg, stop).await }
    });
    let mut h3 = tokio::spawn({
        let db = db.clone();
        let layout = layout.clone();
        let stop = stop_rx.clone();
        async move { election::campaign_until_leader(&db, &layout, cfg, stop).await }
    });

    let winner = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            r = &mut h1 => (1, r.unwrap().unwrap().unwrap()),
            r = &mut h2 => (2, r.unwrap().unwrap().unwrap()),
            r = &mut h3 => (3, r.unwrap().unwrap().unwrap()),
        }
    })
    .await
    .unwrap();

    assert_eq!(winner.1.fence.epoch(), 1);

    tokio::time::sleep(Duration::from_millis(150)).await;
    if winner.0 != 1 {
        assert!(!h1.is_finished());
    }
    if winner.0 != 2 {
        assert!(!h2.is_finished());
    }
    if winner.0 != 3 {
        assert!(!h3.is_finished());
    }

    stop_tx.send_replace(true);
    for (idx, h) in [(1, h1), (2, h2), (3, h3)] {
        if idx != winner.0 {
            assert!(h.await.unwrap().unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn test_election_step_down() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    let base = cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();
    let cfg = ElectionConfig::default();

    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let first = election::campaign_until_leader(&db, &layout, cfg, stop_rx.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.fence.epoch(), 1);

    let standby = tokio::spawn({
        let db = db.clone();
        let layout = layout.clone();
        async move { election::campaign_until_leader(&db, &layout, cfg, stop_rx).await }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!standby.is_finished());

    let store = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::clone(&first.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(store.fence.epoch(), 1);
    step_down_store(&store).await.unwrap();

    let second = tokio::time::timeout(Duration::from_secs(2), standby)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.fence.epoch(), 2);

    let key = layout.pack_meta_key(Meta::LeaderEpoch);
    let raw = db
        .read(
            TxOp::ElectionObserve,
            TxBudget::Op,
            key.as_slice(),
            |tx, key| Box::pin(async move { tx.get(key, false).await.map_err(Error::from) }),
        )
        .await
        .unwrap()
        .unwrap();
    let rec = LeaderEpochRecord::decode(&raw, Meta::LeaderEpoch.name().as_bytes()).unwrap();
    assert_eq!(rec.epoch, 2);
    assert_eq!(rec.state, LEADER_STATE_ACTIVE);
    assert_eq!(rec.owner, second.fence.owner());
}

#[tokio::test]
async fn test_election_lease_expiry() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();
    let cfg = ElectionConfig {
        lease_ms: 400,
        renew_interval_ms: 100,
        self_fence_ms: 280,
        ..ElectionConfig::default()
    };

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let first = election::campaign_until_leader(&db, &layout, cfg, stop_rx.clone())
        .await
        .unwrap()
        .unwrap();
    let renew_task = tokio::spawn(election::run_renewer(
        db.clone(),
        layout.clone(),
        first.clone(),
        cfg,
        stop_rx.clone(),
    ));

    let (_standby_stop, standby_rx) = tokio::sync::watch::channel(false);
    let standby = tokio::spawn({
        let db = db.clone();
        let layout = layout.clone();
        async move { election::campaign_until_leader(&db, &layout, cfg, standby_rx).await }
    });

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(!standby.is_finished());
    assert!(!renew_task.is_finished());

    stop_tx.send_replace(true);
    renew_task.await.unwrap().unwrap();

    let second = tokio::time::timeout(Duration::from_secs(3), standby)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.fence.epoch(), 2);
}

#[tokio::test]
async fn test_startup_expired_lease() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    let cfg = ElectionConfig {
        lease_ms: 300,
        renew_interval_ms: 80,
        self_fence_ms: 200,
        ..ElectionConfig::default()
    };
    let base = cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let first = election::campaign_until_leader(&db, &layout, cfg, stop_rx)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(240)).await;

    let err = match Backend::open_leader(
        ClusterDb::new(db, cluster_id, base),
        cluster_id,
        first.clone(),
        BackendConfig {
            election: cfg,
            ..BackendConfig::default()
        },
    )
    .await
    {
        Ok(_) => panic!("expired lease must fail startup"),
        Err(err) => err,
    };
    assert!(matches!(err, Error::LeadershipLost));
    assert!(first.fence.is_lost());
}

#[tokio::test]
async fn test_startup_preempted() {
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

    let second = election::try_campaign(&db, &layout, cfg, [8; 16], 1, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.fence.epoch(), 2);

    let err = match Backend::open_leader(
        ClusterDb::new(db, cluster_id, base),
        cluster_id,
        first.clone(),
        BackendConfig {
            election: cfg,
            ..BackendConfig::default()
        },
    )
    .await
    {
        Ok(_) => panic!("preempted leader must fail startup"),
        Err(err) => err,
    };
    assert!(matches!(err, Error::LeadershipLost));
    assert!(first.fence.is_lost());
}

#[tokio::test]
async fn test_leader_fencing() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    let cfg = ElectionConfig {
        lease_ms: 300,
        renew_interval_ms: 80,
        self_fence_ms: 200,
        ..ElectionConfig::default()
    };
    let base = cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let first = election::campaign_until_leader(&db, &layout, cfg, stop_rx.clone())
        .await
        .unwrap()
        .unwrap();
    let old_store = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::clone(&first.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();
    let written = old_store
        .cas_txn(put_txn(b"/registry/pods/fence-keep", b"v1", 0))
        .await
        .unwrap();
    assert!(written.succeeded);

    let mut backend = Backend::open_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        cluster_id,
        first.clone(),
        BackendConfig {
            election: cfg,
            ..BackendConfig::default()
        },
    )
    .await
    .unwrap();

    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let second = loop {
        let hb_raw = db
            .read(
                TxOp::ElectionObserve,
                TxBudget::Op,
                hb_key.as_slice(),
                |tx, key| Box::pin(async move { tx.get(key, false).await.map_err(Error::from) }),
            )
            .await
            .unwrap()
            .unwrap();
        let hb = LeaderHeartbeatRecord::decode(&hb_raw, Meta::LeaderHeartbeat.name().as_bytes())
            .unwrap();
        if let Some(won) = election::try_campaign(&db, &layout, cfg, [9; 16], hb.epoch, hb.seq)
            .await
            .unwrap()
        {
            break won;
        }
    };
    assert_eq!(second.fence.epoch(), 2);
    let new_store = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::clone(&second.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();

    let lost = tokio::time::timeout(Duration::from_secs(2), backend.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(lost, Error::LeadershipLost));
    backend.shutdown().await.unwrap();

    let err = old_store
        .cas_txn(put_txn(b"/registry/pods/fence-stale", b"v2", 0))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));

    let err = old_store
        .put_lease(10, now_ms() + 10_000)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));

    let err = old_store.compact(written.revision).await.unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));

    let active_expiry = now_ms() + 60_000;
    let active_lease = new_store.put_lease(60, active_expiry).await.unwrap();
    let mut active_handle = ExpiredLease::for_test(active_lease, active_expiry);
    let err = old_store
        .revoke_lease_step(
            &mut active_handle,
            256,
            LeaseConfig::default().revoke_page_bytes,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));
    assert_eq!(
        active_handle,
        ExpiredLease::for_test(active_lease, active_expiry)
    );
    assert!(
        !lease_record(&new_store, active_lease)
            .await
            .unwrap()
            .revoking
    );

    let third = election::try_campaign(&db, &layout, cfg, [10; 16], 2, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(third.fence.epoch(), 3);
    assert!(!new_store.fence.is_lost());
    let err = new_store
        .revoke_lease_step(
            &mut active_handle,
            256,
            LeaseConfig::default().revoke_page_bytes,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));
    assert_eq!(
        active_handle,
        ExpiredLease::for_test(active_lease, active_expiry)
    );
    assert!(new_store.fence.is_lost());
    assert!(
        !lease_record(&new_store, active_lease)
            .await
            .unwrap()
            .revoking
    );

    assert_eq!(
        new_store
            .range(point_query(b"/registry/pods/fence-stale"))
            .await
            .unwrap()
            .count,
        0
    );
}

#[tokio::test]
async fn test_watch_head_and_create_fenced() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    let base = cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();
    let cfg = ElectionConfig::default();

    let first = election::try_campaign(&db, &layout, cfg, [21; 16], 0, 0)
        .await
        .unwrap()
        .unwrap();
    let old_a = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::clone(&first.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();
    let old_b = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::new(election::LeaderFence::new(first.fence.epoch(), [21; 16])),
        MvccConfig::default(),
    )
    .await
    .unwrap();

    let second = election::try_campaign(&db, &layout, cfg, [22; 16], 1, 1)
        .await
        .unwrap()
        .unwrap();
    let new_store = open_mvcc_leader(
        ClusterDb::new(db.clone(), cluster_id, base),
        Arc::clone(&second.fence),
        MvccConfig::default(),
    )
    .await
    .unwrap();
    let written = new_store
        .cas_txn(put_txn(b"/registry/pods/new-leader-write", b"v1", 0))
        .await
        .unwrap();
    assert!(written.succeeded);

    assert!(!old_a.fence.is_lost());
    let err = old_a.current_revision().await.unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));
    assert!(old_a.fence.is_lost());

    assert!(!old_b.fence.is_lost());
    let err = old_b.watch_create_snapshot().await.unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));
    assert!(old_b.fence.is_lost());
}

#[tokio::test]
async fn test_raft_term_tracks_epoch() {
    use kubefoundation_proto::etcdserverpb::StatusRequest;
    use kubefoundation_proto::etcdserverpb::maintenance_server::Maintenance;

    let cluster_id = random_cluster();
    let b1 = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let put = b1
        .kv_service()
        .txn(Request::new(TxnRequest {
            compare: vec![ProtoCompare {
                result: 0,
                target: CompareTarget::Mod as i32,
                key: Bytes::from_static(b"/registry/pods/term"),
                target_union: Some(TargetUnion::ModRevision(0)),
                range_end: Bytes::new(),
            }],
            success: vec![RequestOp {
                request: Some(OpRequest::RequestPut(PutRequest {
                    key: Bytes::from_static(b"/registry/pods/term"),
                    value: Bytes::from_static(b"v1"),
                    ..PutRequest::default()
                })),
            }],
            failure: vec![],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(put.header.unwrap().raft_term, 1);

    let lease = b1
        .lease_service()
        .lease_grant(Request::new(LeaseGrantRequest { ttl: 10, id: 0 }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(lease.header.unwrap().raft_term, 1);
    b1.shutdown().await.unwrap();

    let b2 = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let status = b2
        .maintenance_service()
        .status(Request::new(StatusRequest {}))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.leader, 2);
    assert_eq!(status.raft_term, 2);
    assert_eq!(status.header.unwrap().raft_term, 2);
    b2.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_local_lost_fence() {
    let store = new_store().await;
    let written = store
        .cas_txn(put_txn(b"/registry/pods/local-fence", b"v1", 0))
        .await
        .unwrap();
    assert!(written.succeeded);

    store.fence.mark_lost();

    let err = store
        .cas_txn(put_txn(
            b"/registry/pods/local-fence",
            b"v2",
            written.revision,
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));

    let err = store.put_lease(10, now_ms() + 10_000).await.unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));

    let err = store.compact(written.revision).await.unwrap_err();
    assert!(matches!(err, Error::LeadershipLost));

    let got = store
        .range(point_query(b"/registry/pods/local-fence"))
        .await
        .unwrap();
    assert_eq!(got.count, 1);
    assert_eq!(got.kvs[0].value, Bytes::from_static(b"v1"));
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

    let mut exact = pods_query(false, 300);
    exact.span = KeySpan::Range {
        start: next_cursor.clone(),
        end: Bytes::from_static(b"/registry/pods0"),
    };
    exact.revision = rev;
    let exact_res = store.range(exact.clone()).await.unwrap();
    assert_eq!(exact_res.count, 300);
    assert_eq!(exact_res.kvs.len(), 300);
    assert!(!exact_res.more);

    let retry_res = store.range(exact).await.unwrap();
    assert_eq!(retry_res.count, 300);
    assert_eq!(retry_res.kvs.len(), 300);
    assert!(!retry_res.more);

    let mut smaller = pods_query(false, 200);
    smaller.span = KeySpan::Range {
        start: next_cursor,
        end: Bytes::from_static(b"/registry/pods0"),
    };
    smaller.revision = rev;
    smaller.keys_only = true;
    let mid = store.range(smaller).await.unwrap();
    assert_eq!(mid.count, 300);
    assert_eq!(mid.kvs.len(), 200);
    assert!(mid.more);
    assert!(mid.kvs.iter().all(|kv| kv.value.is_empty()));

    let mut tail = pods_query(false, 200);
    tail.span = KeySpan::Range {
        start: continue_key(&mid.kvs.last().unwrap().key),
        end: Bytes::from_static(b"/registry/pods0"),
    };
    tail.revision = rev;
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
async fn test_stale_leader_historical_read_after_reclaim() {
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

pub(super) async fn write_multi_put(store: &Mvcc, entries: &[(&[u8], &[u8])]) -> i64 {
    let items: Vec<(Bytes, Bytes)> = entries
        .iter()
        .map(|(k, v)| (Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)))
        .collect();
    store
        .write_events(TxOp::TxnCas, TxBudget::Op, &items, |mvcc, items, txn| {
            Box::pin(async move {
                let (rv, olds) = {
                    let tx = txn.tx();
                    let (rv, ()) = futures::try_join!(
                        async { tx.get_read_version().await.map_err(Error::from) },
                        mvcc.fence_leader(tx),
                    )?;
                    let mut olds = Vec::with_capacity(items.len());
                    for (key, _) in items {
                        let latest_raw = tx
                            .get(&mvcc.cluster.layout.pack_latest_key(key), false)
                            .await?;
                        olds.push(
                            latest_raw
                                .as_deref()
                                .map(|raw| crate::layout::LatestRecord::decode(raw, key))
                                .transpose()?,
                        );
                    }
                    (rv, olds)
                };
                txn.set_read_version(rv);
                for ((key, value), old) in items.iter().zip(olds) {
                    txn.put(key, value, 0, old.as_ref())?;
                }
                Ok(WriteStep::Commit(()))
            })
        })
        .await
        .unwrap()
        .1
        .unwrap()
}

fn keys_in_bucket(prefix: &str, target_bucket: i64, count: usize) -> Vec<Vec<u8>> {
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
async fn test_lease_mark_revoking_conflict() {
    let store = Arc::new(new_store().await);
    let lessor = new_lessor(Arc::clone(&store));
    let (id, _) = lessor.grant(60).await.unwrap();
    let existing = b"/registry/pods/existing";
    let early_key = b"/registry/pods/a-inflight-early";
    let late_key = b"/registry/pods/inflight-late";
    let after_delete_key = b"/registry/pods/inflight-after-delete";
    store
        .cas_txn(leased_put(existing, b"v1", 0, id))
        .await
        .unwrap();

    let early_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut early_mtxn = store.new_txn(&early_tx);
    assert!(matches!(
        store
            .prepare_cas(&mut early_mtxn, &leased_put(early_key, b"early", 0, id))
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));

    let late_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut late_mtxn = store.new_txn(&late_tx);
    assert!(matches!(
        store
            .prepare_cas(&mut late_mtxn, &leased_put(late_key, b"late", 0, id))
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));

    let after_delete_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut after_delete_mtxn = store.new_txn(&after_delete_tx);
    assert!(matches!(
        store
            .prepare_cas(
                &mut after_delete_mtxn,
                &leased_put(after_delete_key, b"after-delete", 0, id),
            )
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));

    early_tx.commit().await.unwrap();
    assert_eq!(store.range(point_query(early_key)).await.unwrap().count, 1);
    assert!(attachment_exists(&store, id, early_key).await);

    let page_bytes = LeaseConfig::default().revoke_page_bytes;
    let expiry_ms = lease_record(&store, id).await.unwrap().expire_at_ms;
    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 1, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Continue
    );
    assert!(lease_record(&store, id).await.unwrap().revoking);

    assert_eq!(late_tx.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(store.range(point_query(late_key)).await.unwrap().count, 0);
    assert!(!attachment_exists(&store, id, late_key).await);

    assert!(matches!(
        store
            .cas_txn(leased_put(late_key, b"after-mark", 0, id))
            .await,
        Err(Error::LeaseNotFound)
    ));

    let mismatch = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..leased_put(existing, b"stale", 0, id)
        })
        .await
        .unwrap();
    assert!(!mismatch.succeeded);
    assert_eq!(mismatch.kv.unwrap().value.as_ref(), b"v1");

    while store
        .revoke_lease_step(&mut lease, 256, page_bytes)
        .await
        .unwrap()
        == RevokeStep::Continue
    {}
    assert_eq!(store.range(point_query(existing)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(early_key)).await.unwrap().count, 0);
    assert!(!attachment_exists(&store, id, existing).await);
    assert!(!attachment_exists(&store, id, early_key).await);

    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id).await.is_none());
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from(store.cluster.layout.lease_expiry_range()),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );

    assert_eq!(
        after_delete_tx.commit().await.unwrap_err().code(),
        NOT_COMMITTED
    );
    assert_eq!(
        store
            .range(point_query(after_delete_key))
            .await
            .unwrap()
            .count,
        0
    );
    assert!(!attachment_exists(&store, id, after_delete_key).await);
}

#[tokio::test]
async fn test_lease_recover_revoking_future_expiry() {
    let store = Arc::new(new_store().await);
    let expiry_ms = now_ms() + 60_000;
    let id = store.put_lease(60, expiry_ms).await.unwrap();
    let key = b"/registry/pods/recover-revoking-a";
    let key2 = b"/registry/pods/recover-revoking-b";
    store.cas_txn(leased_put(key, b"v", 0, id)).await.unwrap();
    store.cas_txn(leased_put(key2, b"v", 0, id)).await.unwrap();
    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 1, LeaseConfig::default().revoke_page_bytes)
            .await
            .unwrap(),
        RevokeStep::Continue
    );

    let lessor = Arc::new(Lessor::new(Arc::clone(&store), LeaseConfig::default()));
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let reaper = tokio::spawn(run_reaper(Arc::clone(&lessor), stop_rx));
    tokio::time::timeout(Duration::from_secs(5), async {
        while lease_record(&store, id).await.is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(store.range(point_query(key)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(key2)).await.unwrap().count, 0);
    assert!(!attachment_exists(&store, id, key).await);
    assert!(!attachment_exists(&store, id, key2).await);
    drop(_stop_tx);
    reaper.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_lessor_expiry_index_and_dangling_data_loss() {
    use futures::{StreamExt, TryStreamExt, stream};

    let store = Arc::new(new_store().await);
    let lessor = Arc::new(Lessor::new(
        Arc::clone(&store),
        LeaseConfig {
            scan_interval_ms: 50,
            ..LeaseConfig::default()
        },
    ));
    let (active_id, _) = lessor.grant(60).await.unwrap();
    let active_expiry = lease_record(&store, active_id).await.unwrap().expire_at_ms;
    let (promoted_id, _) = lessor.grant(60).await.unwrap();
    let promoted_expiry = lease_record(&store, promoted_id)
        .await
        .unwrap()
        .expire_at_ms;
    let promoted_key = b"/registry/pods/promoted-revoking-a";
    let promoted_key2 = b"/registry/pods/promoted-revoking-b";
    store
        .cas_txn(leased_put(promoted_key, b"v", 0, promoted_id))
        .await
        .unwrap();
    store
        .cas_txn(leased_put(promoted_key2, b"v", 0, promoted_id))
        .await
        .unwrap();
    let mut promoted_lease = ExpiredLease::for_test(promoted_id, promoted_expiry);
    assert_eq!(
        store
            .revoke_lease_step(
                &mut promoted_lease,
                1,
                LeaseConfig::default().revoke_page_bytes,
            )
            .await
            .unwrap(),
        RevokeStep::Continue
    );

    let missed_id = store.put_lease(5, now_ms() - 10).await.unwrap();
    let missed_revoking_expiry = now_ms() + 60_000;
    let missed_revoking_id = store.put_lease(60, missed_revoking_expiry).await.unwrap();
    let missed_revoking_key = b"/registry/pods/missed-revoking-a";
    let missed_revoking_key2 = b"/registry/pods/missed-revoking-b";
    store
        .cas_txn(leased_put(missed_revoking_key, b"v", 0, missed_revoking_id))
        .await
        .unwrap();
    store
        .cas_txn(leased_put(
            missed_revoking_key2,
            b"v",
            0,
            missed_revoking_id,
        ))
        .await
        .unwrap();
    let mut missed_lease = ExpiredLease::for_test(missed_revoking_id, missed_revoking_expiry);
    assert_eq!(
        store
            .revoke_lease_step(
                &mut missed_lease,
                1,
                LeaseConfig::default().revoke_page_bytes,
            )
            .await
            .unwrap(),
        RevokeStep::Continue
    );

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let reaper = tokio::spawn(run_reaper(Arc::clone(&lessor), stop_rx));
    tokio::time::timeout(Duration::from_secs(5), async {
        while lease_record(&store, missed_id).await.is_some()
            || lease_record(&store, missed_revoking_id).await.is_some()
            || lease_record(&store, promoted_id).await.is_some()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        store
            .range(point_query(missed_revoking_key))
            .await
            .unwrap()
            .count,
        0
    );
    assert_eq!(
        store.range(point_query(promoted_key)).await.unwrap().count,
        0
    );

    let granted = stream::iter(0..20)
        .map(|_| lessor.grant(60))
        .buffer_unordered(4)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(granted.len(), 20);
    assert!(lease_record(&store, active_id).await.is_some());

    let mut mismatch_lease = ExpiredLease::for_test(active_id, active_expiry + 1);
    let mismatch_err = store
        .revoke_lease_step(
            &mut mismatch_lease,
            256,
            LeaseConfig::default().revoke_page_bytes,
        )
        .await
        .unwrap_err();
    assert!(matches!(mismatch_err, Error::DataLoss { .. }));
    assert_eq!(
        mismatch_lease,
        ExpiredLease::for_test(active_id, active_expiry + 1)
    );

    let active_commit = store.cluster.codec.versionstamp(active_id);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(&store.cluster.layout.pack_lease_record_key(active_commit));
    tx.commit().await.unwrap();
    let mut dangling_lease = ExpiredLease::for_test(active_id, active_expiry);
    let dangling_err = store
        .revoke_lease_step(
            &mut dangling_lease,
            256,
            LeaseConfig::default().revoke_page_bytes,
        )
        .await
        .unwrap_err();
    assert!(matches!(dangling_err, Error::DataLoss { .. }));

    let dangling_due_id = store.put_lease(5, now_ms() - 10).await.unwrap();
    let dangling_due_commit = store.cluster.codec.versionstamp(dangling_due_id);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(
        &store
            .cluster
            .layout
            .pack_lease_record_key(dangling_due_commit),
    );
    tx.commit().await.unwrap();

    let reaper_err = tokio::time::timeout(Duration::from_secs(5), reaper)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(reaper_err, Error::DataLoss { .. }));
    drop(stop_tx);
}

#[tokio::test]
async fn test_revoke_page_batch() {
    use futures::{StreamExt, TryStreamExt, stream};

    let store = Arc::new(new_store().await);
    let expiry_ms = now_ms() + 60_000;
    let id = store.put_lease(60, expiry_ms).await.unwrap();
    stream::iter(0..600)
        .map(|i| {
            let store = &store;
            async move {
                let key = format!("/registry/pods/batch-{i:04}");
                store.cas_txn(leased_put(key.as_bytes(), b"v", 0, id)).await
            }
        })
        .buffered(8)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    let mut steps = 0usize;
    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    loop {
        steps += 1;
        if store
            .revoke_lease_step(&mut lease, 256, LeaseConfig::default().revoke_page_bytes)
            .await
            .unwrap()
            == RevokeStep::Done
        {
            break;
        }
    }
    assert_eq!(steps, 3);
    assert_eq!(store.range(pods_query(true, 1)).await.unwrap().count, 0);
    assert!(lease_record(&store, id).await.is_none());

    let commit = store.cluster.codec.versionstamp(id);
    let attach_bounds = store.cluster.layout.lease_attachment_range(commit);
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from((attach_bounds.0.as_slice(), attach_bounds.1.as_slice())),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from(store.cluster.layout.lease_expiry_range()),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );

    let (mut begin, end) = store.cluster.layout.change_range();
    let mut groups: std::collections::BTreeMap<CommitVersion, Vec<u16>> =
        std::collections::BTreeMap::new();
    loop {
        let rows = store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption {
                    limit: Some(256),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await
            .unwrap();
        for row in rows.iter() {
            let (_, rev_commit, seq) = store.cluster.layout.unpack_change_key(row.key()).unwrap();
            let change = ChangeRecord::decode(row.value(), row.key()).unwrap();
            if change.op == OP_DELETE {
                groups.entry(rev_commit).or_default().push(seq);
            }
        }
        if !rows.more() {
            break;
        }
        begin = continue_key(rows.last().unwrap().key()).to_vec();
    }
    assert_eq!(groups.len(), 3);
    let mut total_deleted = 0usize;
    for mut seqs in groups.into_values() {
        seqs.sort_unstable();
        let expected: Vec<u16> = (0..seqs.len() as u16).collect();
        assert_eq!(seqs, expected);
        total_deleted += seqs.len();
    }
    assert_eq!(total_deleted, 600);
}

#[tokio::test]
async fn test_revoke_page_stale_attachments() {
    let store = new_store().await;
    let expiry_ms = now_ms() - 10;
    let id = store.put_lease(5, expiry_ms).await.unwrap();
    let replacement = store.put_lease(60, now_ms() + 60_000).await.unwrap();

    let k_live = b"/registry/pods/stale-live";
    let k_overwritten = b"/registry/pods/stale-overwritten";
    let k_deleted = b"/registry/pods/stale-deleted";
    let k_recreated = b"/registry/pods/stale-recreated";

    store
        .cas_txn(leased_put(k_live, b"live", 0, id))
        .await
        .unwrap();
    store
        .cas_txn(leased_put(k_overwritten, b"rep", 0, replacement))
        .await
        .unwrap();
    let del_rev = store
        .cas_txn(put_txn(k_deleted, b"gone", 0))
        .await
        .unwrap()
        .revision;
    store.cas_txn(delete_txn(k_deleted, del_rev)).await.unwrap();
    store
        .cas_txn(put_txn(k_recreated, b"free", 0))
        .await
        .unwrap();

    let commit = store.cluster.codec.versionstamp(id);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    for k in [
        k_overwritten.as_slice(),
        k_deleted.as_slice(),
        k_recreated.as_slice(),
    ] {
        tx.set(
            &store.cluster.layout.pack_lease_attachment_key(commit, k),
            &[],
        );
    }
    tx.commit().await.unwrap();

    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 256, LeaseConfig::default().revoke_page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id).await.is_none());

    assert_eq!(store.range(point_query(k_live)).await.unwrap().count, 0);
    assert_eq!(
        store.range(point_query(k_overwritten)).await.unwrap().kvs[0].lease,
        replacement
    );
    assert_eq!(
        store.range(point_query(k_recreated)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        b"free"
    );
    let bounds = store.cluster.layout.lease_attachment_range(commit);
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from((bounds.0.as_slice(), bounds.1.as_slice())),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 2);
}

#[tokio::test]
async fn test_counter_root() {
    let store = new_store().await;
    let root_count = || RangeQuery {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/"),
            end: Bytes::from_static(b"/registry0"),
        },
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: true,
    };
    let root_list = |limit: i64| RangeQuery {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/"),
            end: Bytes::from_static(b"/registry0"),
        },
        revision: 0,
        limit,
        keys_only: false,
        count_only: false,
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
                    let (rv, latests) = {
                        let tx = txn.tx();
                        let (rv, ()) = futures::try_join!(
                            async { tx.get_read_version().await.map_err(Error::from) },
                            mvcc.fence_leader(tx),
                        )?;
                        let mut latests = Vec::with_capacity(keys.len());
                        for key in keys {
                            let raw = tx
                                .get(&mvcc.cluster.layout.pack_latest_key(key.as_bytes()), false)
                                .await?
                                .unwrap();
                            latests
                                .push(crate::layout::LatestRecord::decode(&raw, key.as_bytes())?);
                        }
                        (rv, latests)
                    };
                    txn.set_read_version(rv);
                    for (key, latest) in keys.iter().zip(latests) {
                        txn.delete(&Bytes::copy_from_slice(key.as_bytes()), &latest)?;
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
    let root_count = RangeQuery {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/"),
            end: Bytes::from_static(b"/registry0"),
        },
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: true,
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
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: 0,
            limit: 5,
            keys_only: false,
            count_only: false,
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
        .range(RangeQuery {
            span: KeySpan::Range {
                start: continue_key(&first.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
            limit: 5,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap();
    assert_eq!(second.count, 7);
    assert!(second.more);
    assert_eq!(second.kvs.len(), 5);

    let third = store
        .range(RangeQuery {
            span: KeySpan::Range {
                start: continue_key(&second.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
            limit: 5,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap();
    assert_eq!(third.count, 2);
    assert!(!third.more);
    assert_eq!(third.kvs.len(), 2);

    let hist_count = store
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
            limit: 0,
            keys_only: false,
            count_only: true,
        })
        .await
        .unwrap();
    assert_eq!(hist_count.count, 12);
    assert!(hist_count.kvs.is_empty());
    assert!(!hist_count.more);

    let non_dir_count = store
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/k02"),
                end: Bytes::from_static(b"/registry/pods/ns/k10"),
            },
            revision: 0,
            limit: 0,
            keys_only: false,
            count_only: true,
        })
        .await
        .unwrap();
    assert_eq!(non_dir_count.count, 7);
    assert!(non_dir_count.kvs.is_empty());
    assert!(!non_dir_count.more);

    let non_dir_page = store
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/k02"),
                end: Bytes::from_static(b"/registry/pods/ns/k10"),
            },
            revision: 0,
            limit: 3,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap();
    assert_eq!(non_dir_page.count, 7);
    assert!(non_dir_page.more);
    assert_eq!(non_dir_page.kvs.len(), 3);

    let full_hist = store
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: first.revision,
            limit: 0,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap();
    assert_eq!(full_hist.count, 12);
    assert_eq!(full_hist.kvs.len(), 12);
    assert!(!full_hist.more);

    let full_cur = store
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/ns/"),
                end: Bytes::from_static(b"/registry/pods/ns0"),
            },
            revision: 0,
            limit: 0,
            keys_only: false,
            count_only: false,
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
    for limit in [0, 5] {
        let res = store
            .range(RangeQuery {
                span: KeySpan::Range {
                    start: Bytes::from_static(b"/registry/pods/empty-ns/"),
                    end: Bytes::from_static(b"/registry/pods/empty-ns0"),
                },
                revision: 0,
                limit,
                keys_only: false,
                count_only: false,
            })
            .await
            .unwrap();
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
        .range(RangeQuery {
            span: KeySpan::Range {
                start: continue_key(&first.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: first.revision,
            limit: 5,
            keys_only: false,
            count_only: false,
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
        .range(RangeQuery {
            span: KeySpan::Range {
                start: continue_key(&first.kvs.last().unwrap().key),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: first.revision,
            limit: 10,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(cache_hit_compacted, Error::Compacted));

    let cache_miss_compacted = store
        .range(RangeQuery {
            span: KeySpan::Range {
                start: Bytes::from_static(b"/registry/pods/h01"),
                end: Bytes::from_static(b"/registry/pods0"),
            },
            revision: write_rev,
            limit: 5,
            keys_only: false,
            count_only: false,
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

    let query = pods_query(false, 0);
    let end_bound = query.span.end();
    let (begin, end) = store
        .cluster
        .layout
        .latest_range(query.span.start(), end_bound.as_deref());

    let fixed_snapshot = ReadSnapshot {
        read_revision: read_rev,
        header_revision: read_rev,
    };

    let tx_init = store.cluster.db.tx(TxOp::Range).unwrap();
    let init_err = store
        .read_tx_for_test(
            &tx_init,
            AttemptInput {
                query: &query,
                bounds: (&begin, &end),
                snapshot_on_entry: None,
                known_total_on_entry: None,
                counter_target: Some(b"/pods/"),
                outer_kvs_len: 0,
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
        .read_tx_for_test(
            &tx_b0,
            AttemptInput {
                query: &query,
                bounds: (&begin, &end),
                snapshot_on_entry: Some(fixed_snapshot),
                known_total_on_entry: Some(100),
                counter_target: None,
                outer_kvs_len: 0,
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
        .read_tx_for_test(
            &tx_first,
            AttemptInput {
                query: &query,
                bounds: (&begin, &end),
                snapshot_on_entry: Some(fixed_snapshot),
                known_total_on_entry: Some(100),
                counter_target: None,
                outer_kvs_len: 0,
                deadline: tokio::time::Instant::now() + Duration::from_secs(5),
                max_batches: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(first_part.values.len(), 50);

    let TxAttemptStatus::Continue(next_cursor) = first_part.status else {
        panic!("expected batch boundary handoff cursor");
    };
    let tx_rest = store.cluster.db.tx(TxOp::Range).unwrap();
    let rest = store
        .read_tx_for_test(
            &tx_rest,
            AttemptInput {
                query: &query,
                bounds: (&next_cursor, &end),
                snapshot_on_entry: Some(first_part.snapshot),
                known_total_on_entry: Some(100),
                counter_target: None,
                outer_kvs_len: 50,
                deadline: tokio::time::Instant::now() + Duration::from_secs(5),
                max_batches: 16,
            },
        )
        .await
        .unwrap();
    assert!(matches!(rest.status, TxAttemptStatus::Done));
    let mut combined = first_part.values;
    combined.extend(rest.values);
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
        .range(RangeQuery {
            revision: empty.revision + 10_000_000_000,
            ..point_query(missing)
        })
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

    let hist = store
        .range(RangeQuery {
            revision: r2,
            ..point_query(key)
        })
        .await
        .unwrap();
    assert_eq!(hist.count, 1);
    assert!(!hist.more);
    assert!(hist.revision >= r4 && hist.revision > r2);
    assert_eq!(hist.kvs.len(), 1);
    assert_eq!(hist.kvs[0].key.as_ref(), key);
    assert_eq!(hist.kvs[0].value.as_ref(), multi_val.as_slice());
    assert_eq!(hist.kvs[0].create_revision, r1);
    assert_eq!(hist.kvs[0].mod_revision, r2);
    assert_eq!(hist.kvs[0].version, 2);

    let hist_keys_only = store
        .range(RangeQuery {
            revision: r2,
            keys_only: true,
            ..point_query(key)
        })
        .await
        .unwrap();
    assert_eq!(hist_keys_only.count, 1);
    assert!(!hist_keys_only.more);
    assert!(hist_keys_only.revision >= r4);
    assert_eq!(hist_keys_only.kvs.len(), 1);
    assert!(hist_keys_only.kvs[0].value.is_empty());
    assert_eq!(hist_keys_only.kvs[0].mod_revision, r2);

    let hist_count_only = store
        .range(RangeQuery {
            revision: r2,
            count_only: true,
            ..point_query(key)
        })
        .await
        .unwrap();
    assert_eq!(hist_count_only.count, 1);
    assert!(!hist_count_only.more);
    assert!(hist_count_only.kvs.is_empty());
    assert!(hist_count_only.revision >= r4);

    let deleted_at = store
        .range(RangeQuery {
            revision: r3,
            ..point_query(key)
        })
        .await
        .unwrap();
    assert_eq!(deleted_at.count, 0);
    assert!(deleted_at.kvs.is_empty());
    assert!(!deleted_at.more);
    assert!(deleted_at.revision >= r4);

    let future_live = store
        .range(RangeQuery {
            revision: deleted_at.revision + 10_000_000_000,
            ..point_query(other)
        })
        .await
        .expect_err("future live point query must fail");
    assert!(matches!(future_live, Error::FutureRevision));

    let live_count = store
        .range(RangeQuery {
            count_only: true,
            ..point_query(other)
        })
        .await
        .unwrap();
    assert_eq!(live_count.count, 1);
    assert!(live_count.kvs.is_empty());

    let live_keys = store
        .range(RangeQuery {
            keys_only: true,
            ..point_query(other)
        })
        .await
        .unwrap();
    assert_eq!(live_keys.count, 1);
    assert_eq!(live_keys.kvs.len(), 1);
    assert!(live_keys.kvs[0].value.is_empty());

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
        .range(RangeQuery {
            revision: r1,
            ..point_query(missing)
        })
        .await
        .expect_err("compacted missing point query must fail");
    assert!(matches!(compacted_missing, Error::Compacted));
    assert_eq!(compacted_reader.cached_compact_revision(), r2);

    let compacted_existing = compacted_reader
        .range(RangeQuery {
            revision: r1,
            ..point_query(key)
        })
        .await
        .expect_err("compacted existing point query must fail");
    assert!(matches!(compacted_existing, Error::Compacted));

    let future_after_compact = compacted_reader
        .range(RangeQuery {
            revision: deleted_at.revision + 10_000_000_000,
            ..point_query(missing)
        })
        .await
        .expect_err("future missing point query after compact must fail");
    assert!(matches!(future_after_compact, Error::FutureRevision));
}

#[tokio::test]
async fn test_change_page_soft_budget_first_group_exempt() {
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
async fn test_change_page_multi_window_small_groups() {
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

#[tokio::test]
async fn test_lease_single_step_revoke_and_maybe_committed() {
    let store = Arc::new(new_store().await);
    let page_bytes = LeaseConfig::default().revoke_page_bytes;

    let expiry1 = now_ms() + 60_000;
    let id1 = store.put_lease(60, expiry1).await.unwrap();
    let k1 = b"/registry/pods/single-step-1";
    let k2 = b"/registry/pods/single-step-2";
    store.cas_txn(leased_put(k1, b"v1", 0, id1)).await.unwrap();
    store.cas_txn(leased_put(k2, b"v2", 0, id1)).await.unwrap();

    let mut handle1 = ExpiredLease::for_test(id1, expiry1);
    assert_eq!(
        store
            .revoke_lease_step(&mut handle1, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id1).await.is_none());
    assert_eq!(store.range(point_query(k1)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(k2)).await.unwrap().count, 0);
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from(store.cluster.layout.lease_expiry_range()),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );

    let mut replay_done = ExpiredLease::for_test(id1, expiry1);
    assert_eq!(
        store
            .revoke_lease_step(&mut replay_done, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );

    let expiry2 = now_ms() + 60_000;
    let id2 = store.put_lease(60, expiry2).await.unwrap();
    let ka = b"/registry/pods/maybe-a";
    let kb = b"/registry/pods/maybe-b";
    let kc = b"/registry/pods/maybe-c";
    store.cas_txn(leased_put(ka, b"va", 0, id2)).await.unwrap();
    store.cas_txn(leased_put(kb, b"vb", 0, id2)).await.unwrap();

    let tail_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut tail_mtxn = store.new_txn(&tail_tx);
    assert!(matches!(
        store
            .prepare_cas(&mut tail_mtxn, &leased_put(kc, b"vc", 0, id2))
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));
    tail_tx.commit().await.unwrap();

    let mut first = ExpiredLease::for_test(id2, expiry2);
    assert_eq!(
        store
            .revoke_lease_step(&mut first, 1, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Continue
    );
    assert!(lease_record(&store, id2).await.unwrap().revoking);

    let mut replay_revoking = ExpiredLease::for_test(id2, expiry2);
    assert_eq!(
        store
            .revoke_lease_step(&mut replay_revoking, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id2).await.is_none());
    assert_eq!(store.range(point_query(ka)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(kb)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(kc)).await.unwrap().count, 0);

    let expiry3 = now_ms() + 60_000;
    let id3 = store.put_lease(60, expiry3).await.unwrap();
    let kt1 = b"/registry/pods/interleave-tail-1";
    let kt2 = b"/registry/pods/interleave-tail-2";
    store.cas_txn(leased_put(kt1, b"v1", 0, id3)).await.unwrap();
    let revoke_tx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
    let mut revoke_mtxn = store.new_txn(&revoke_tx);
    let mut handle3 = ExpiredLease::for_test(id3, expiry3);
    assert!(matches!(
        store
            .prepare_revoke_lease_step_for_test(&mut revoke_mtxn, handle3, 256, page_bytes)
            .await
            .unwrap(),
        WriteStep::Commit(RevokeStep::Done)
    ));
    drop(revoke_mtxn);
    store.cas_txn(leased_put(kt2, b"v2", 0, id3)).await.unwrap();
    assert_eq!(revoke_tx.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(
        store
            .revoke_lease_step(&mut handle3, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id3).await.is_none());
    assert_eq!(store.range(point_query(kt1)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(kt2)).await.unwrap().count, 0);

    let expiry4 = now_ms() + 60_000;
    let id4 = store.put_lease(60, expiry4).await.unwrap();
    let id4_new = store.put_lease(60, now_ms() + 60_000).await.unwrap();
    let kr = b"/registry/pods/interleave-rebind";
    let r_kr = store
        .cas_txn(leased_put(kr, b"orig", 0, id4))
        .await
        .unwrap()
        .revision;
    let revoke_rebind_tx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
    let mut revoke_rebind_mtxn = store.new_txn(&revoke_rebind_tx);
    let mut handle4 = ExpiredLease::for_test(id4, expiry4);
    assert!(matches!(
        store
            .prepare_revoke_lease_step_for_test(&mut revoke_rebind_mtxn, handle4, 256, page_bytes)
            .await
            .unwrap(),
        WriteStep::Commit(RevokeStep::Done)
    ));
    drop(revoke_rebind_mtxn);
    let rebound = store
        .cas_txn(leased_put(kr, b"rebound", r_kr, id4_new))
        .await
        .unwrap();
    assert!(rebound.succeeded);
    assert_eq!(
        revoke_rebind_tx.commit().await.unwrap_err().code(),
        NOT_COMMITTED
    );
    assert_eq!(
        store
            .revoke_lease_step(&mut handle4, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id4).await.is_none());
    let live_kr = store.range(point_query(kr)).await.unwrap();
    assert_eq!(live_kr.count, 1);
    assert_eq!(live_kr.kvs[0].value.as_ref(), b"rebound");
    assert_eq!(live_kr.kvs[0].lease, id4_new);
}

#[tokio::test]
async fn test_post_commit_deadline_elapsed_succeeds() {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake};

    struct NotifyWaker(tokio::sync::Notify);
    impl Wake for NotifyWaker {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.notify_one();
        }
    }

    let store = new_store().await;

    let plain_key = store.cluster.layout.pack_meta_key(Meta::CompactRevision);
    let plain_started = Arc::new(AtomicBool::new(false));
    let plain_deadline = tokio::time::Instant::now() + Duration::from_millis(120);
    let plain_ctx = (plain_key.as_slice(), Arc::clone(&plain_started));
    let mut plain_fut = Box::pin(store.cluster.db.write(
        TxOp::ClusterMeta,
        WritePolicy::ReplaySafe,
        TxBudget::Deadline(plain_deadline),
        &plain_ctx,
        |tx, (key, started)| {
            Box::pin(async move {
                let raw = tx.get(key, false).await?.unwrap();
                tx.set(key, &raw);
                started.store(true, Ordering::Release);
                Ok(WriteStep::Commit(7u64))
            })
        },
    ));
    let waker_state = Arc::new(NotifyWaker(tokio::sync::Notify::new()));
    let waker = std::task::Waker::from(Arc::clone(&waker_state));
    let mut plain_done = None;
    loop {
        let notified = waker_state.0.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut cx = Context::from_waker(&waker);
        match plain_fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => {
                plain_done = Some(res);
                break;
            }
            Poll::Pending => {
                if plain_started.load(Ordering::Acquire) {
                    break;
                }
                notified.await;
            }
        }
    }
    let plain_res = match plain_done {
        Some(res) => res,
        None => {
            std::thread::sleep(Duration::from_millis(180));
            assert!(tokio::time::Instant::now() >= plain_deadline);
            plain_fut.await
        }
    };
    assert_eq!(plain_res.unwrap(), 7);

    let stamped_key = Bytes::from_static(b"/registry/pods/post-commit-deadline");
    let stamped_deadline = tokio::time::Instant::now() + Duration::from_millis(120);
    let mut stamped_fut = Box::pin(store.write_events(
        TxOp::TxnCas,
        TxBudget::Deadline(stamped_deadline),
        &stamped_key,
        |mvcc, key, txn| {
            Box::pin(async move {
                let rv = txn.tx().get_read_version().await?;
                mvcc.fence_leader(txn.tx()).await?;
                txn.set_read_version(rv);
                txn.put(key, &Bytes::from_static(b"committed"), 0, None)?;
                Ok(WriteStep::Commit(()))
            })
        },
    ));
    let waker_state2 = Arc::new(NotifyWaker(tokio::sync::Notify::new()));
    let waker2 = std::task::Waker::from(Arc::clone(&waker_state2));
    let mut stamped_done = None;
    loop {
        let notified = waker_state2.0.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut cx = Context::from_waker(&waker2);
        match stamped_fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => {
                stamped_done = Some(res);
                break;
            }
            Poll::Pending => {
                if store.commit_tracker().has_inflight() {
                    break;
                }
                notified.await;
            }
        }
    }
    let (_, rev) = match stamped_done {
        Some(res) => res.unwrap(),
        None => {
            std::thread::sleep(Duration::from_millis(180));
            assert!(tokio::time::Instant::now() >= stamped_deadline);
            stamped_fut.await.unwrap()
        }
    };
    assert!(rev.is_some());
    assert_eq!(store.commit_tracker().dirty_reason(), None);
    assert_eq!(
        store.range(point_query(&stamped_key)).await.unwrap().count,
        1
    );
}

#[tokio::test]
async fn test_counter_byte_exact_and_bounded_depth() {
    let store = new_store().await;
    let keys: &[&[u8]] = &[
        b"/registry/",
        b"/registry/direct",
        b"/registry/dir/",
        b"/registry//x",
        b"/registry/a//b",
        b"/registry/bin/\x00\xff/item",
        b"/registry/1/2/3/4/5/6/7/8/leaf",
        b"/registry/1/2/3/4/5/6/7/8/9/deep",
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
        (
            b"/registry/1/2/3/4/5/6/7/8/",
            b"/registry/1/2/3/4/5/6/7/80",
            2,
        ),
        (
            b"/registry/1/2/3/4/5/6/7/8/9/",
            b"/registry/1/2/3/4/5/6/7/8/90",
            1,
        ),
    ];
    for &(start, end, expected) in prefixes {
        let count_only = store
            .range(count_prefix_query(start, end, 0))
            .await
            .unwrap();
        assert_eq!(count_only.count, expected);
        let full = store
            .range(RangeQuery {
                span: KeySpan::Range {
                    start: Bytes::from_static(start),
                    end: Bytes::from_static(end),
                },
                revision: 0,
                limit: 0,
                keys_only: false,
                count_only: false,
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
async fn test_leader_fence_wait_lost_fail_closed() {
    let fence = election::LeaderFence::new(1, [1; 16]);
    let mut rx = fence.subscribe();
    drop(fence);
    tokio::time::timeout(
        Duration::from_millis(100),
        election::LeaderFence::wait_lost(&mut rx),
    )
    .await
    .expect("wait_lost must return when sender is dropped");
}

#[path = "watch.rs"]
mod watch_tests;
