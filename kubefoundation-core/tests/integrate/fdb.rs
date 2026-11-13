use std::sync::Arc;

use bytes::Bytes;
use foundationdb::options::StreamingMode;
use foundationdb::{Database, RangeOption};
use tokio::join;
use tokio::sync::Barrier;

use crate::command::{CasTxn, Compare, Mutation, RangeQuery};
use crate::error::Error;
use crate::fdb::{FDB, Read, Tx};
use crate::layout::{CRecord, Meta, OP_DELETE, OP_PUT};
use crate::rev::CommitVersion;
use crate::store::compact::resolve_compact;
use crate::store::txn::resolve_unknown;
use crate::store::{
    BootstrapState, Store, StoreOptions, commit, resolve_bootstrap, retry, transaction,
};
use crate::value::CHUNK_SIZE;

const CLUSTER_FILE: &str = "../var/fdb.cluster";

fn random_tag() -> String {
    let mut b = [0u8; 4];
    getrandom::fill(&mut b).expect("getrandom");
    format!("{:08x}", u32::from_le_bytes(b))
}

async fn open_db() -> Database {
    static BOOT: std::sync::OnceLock<foundationdb::api::NetworkAutoStop> =
        std::sync::OnceLock::new();
    let _network = BOOT.get_or_init(|| unsafe { foundationdb::boot() });
    Database::new(Some(CLUSTER_FILE))
        .expect("var/fdb.cluster unreachable; run scripts/start-fdb.sh")
}

async fn unique_store(tag: &str) -> Store {
    let db = open_db().await;
    Store::bootstrap(
        FDB::new(db),
        &StoreOptions {
            directory: vec!["kf-test".into(), format!("{tag}-{}", random_tag())],
            cluster_id: 42,
        },
    )
    .await
    .expect("bootstrap")
}

async fn try_shared_store(dir: &str) -> Result<Store, Error> {
    let db = open_db().await;
    Store::bootstrap(
        FDB::new(db),
        &StoreOptions {
            directory: vec!["kf-test".into(), dir.to_string()],
            cluster_id: 42,
        },
    )
    .await
}

async fn shared_store(dir: &str) -> Store {
    try_shared_store(dir).await.expect("bootstrap")
}

fn put_txn(key: &[u8], value: &[u8], mod_rev: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Mod(mod_rev),
        then: Mutation::Put {
            value: Bytes::copy_from_slice(value),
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

fn point_query(key: &[u8]) -> RangeQuery {
    let mut end = key.to_vec();
    end.push(0);
    RangeQuery {
        start: Bytes::copy_from_slice(key),
        end: Some(Bytes::from(end)),
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
}

fn pods_query(count_only: bool, limit: i64) -> RangeQuery {
    RangeQuery {
        start: Bytes::from_static(b"/registry/pods/"),
        end: Some(Bytes::from_static(b"/registry/pods0")),
        revision: 0,
        limit,
        keys_only: false,
        count_only,
    }
}

#[tokio::test]
async fn test_bootstrap_concurrent() {
    let dir = format!("members-{}", random_tag());
    let (a, b, c) = join!(
        try_shared_store(&dir),
        try_shared_store(&dir),
        try_shared_store(&dir)
    );
    let stores: Vec<_> = [a, b, c]
        .into_iter()
        .filter_map(|result| match result {
            Ok(store) => Some(store),
            Err(Error::Fdb(e)) if e.code() == 1020 => None,
            Err(e) => panic!("unexpected bootstrap error: {e}"),
        })
        .collect();
    assert!(!stores.is_empty());
    let mut ids: Vec<_> = stores.iter().map(Store::member_id).collect();
    ids.sort_unstable();
    assert!(ids[0] >= 1);
    assert!(ids.windows(2).all(|pair| pair[0] != pair[1]));
    for store in &stores {
        assert_eq!(store.cluster_id(), stores[0].cluster_id());
        assert_eq!(store.codec.base(), stores[0].codec.base());
    }
}

#[tokio::test]
async fn test_cluster_identity() {
    let dir = format!("identity-{}", random_tag());
    let store = shared_store(&dir).await;
    assert_eq!(store.cluster_id(), 42);
    for cluster_id in [0, 43] {
        let error = Store::bootstrap(
            FDB::new(open_db().await),
            &StoreOptions {
                directory: vec!["kf-test".into(), dir.clone()],
                cluster_id,
            },
        )
        .await
        .err()
        .expect("invalid cluster identity must fail");
        assert!(matches!(error, Error::Invalid(_)));
    }
    let reopened = shared_store(&dir).await;
    assert_eq!(reopened.cluster_id(), 42);
    assert_eq!(reopened.member_id(), store.member_id() + 1);
    assert_eq!(reopened.codec.base(), store.codec.base());
}

async fn marker_id(store: &Store, meta: Meta) -> [u8; 16] {
    let db = open_db().await;
    let tx = db.create_trx().unwrap();
    let marker = tx
        .get(&store.layout.m_key(meta), false)
        .await
        .unwrap()
        .unwrap();
    marker[..16].try_into().unwrap()
}

#[tokio::test]
async fn test_bootstrap_recovery() {
    let dir = format!("member-recovery-{}", random_tag());
    let store = shared_store(&dir).await;
    let req_id = marker_id(&store, Meta::MemberRequest).await;
    let mut state = BootstrapState {
        directory: vec!["kf-test".into(), dir.clone()],
        cluster_id: 42,
        req_id,
        layout: None,
        first_member_id: Some(store.member_id() as i64),
    };
    let db = open_db().await;
    let tx = Tx::new(db.create_trx().unwrap());
    let recovered = match resolve_bootstrap(&tx, &mut state).await {
        Ok(Some(info)) => info,
        _ => panic!("bootstrap recovery failed"),
    };
    assert_eq!(recovered.member_id as u64, store.member_id());
    assert_eq!(recovered.cluster_id, store.cluster_id());
    assert_eq!(recovered.base, store.codec.base());

    let other = shared_store(&dir).await;
    assert_ne!(other.member_id(), store.member_id());
    let tx = Tx::new(db.create_trx().unwrap());
    assert!(matches!(
        resolve_bootstrap(&tx, &mut state).await,
        Err(Error::CommitUnknown)
    ));
}

#[tokio::test]
async fn test_kv_roundtrip() {
    let store = unique_store("roundtrip").await;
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

    let db = open_db().await;
    let tx = db.create_trx().unwrap();
    let rows = tx
        .get_range(&RangeOption::from(store.layout.c_all_range()), 1, true)
        .await
        .unwrap();
    assert!(!rows.more());
    let changes: Vec<CRecord> = rows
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
        (OP_PUT, store.codec.versionstamp(rev1)),
        (OP_DELETE, store.codec.versionstamp(rev2)),
    ]
    .map(|(op, prev_commit)| CRecord {
        op,
        prev_tombstone: false,
        prev_commit,
        key: Bytes::from_static(key),
    });
    assert_eq!(changes, expected);
}

#[tokio::test]
async fn test_stale_mod_compare() {
    let store = unique_store("else").await;
    let key = b"/registry/pods/stale";
    store.cas_txn(put_txn(key, b"current", 0)).await.unwrap();

    let mut txn = put_txn(key, b"new", 0);
    txn.get_on_failure = true;
    let out = store.cas_txn(txn).await.unwrap();
    assert!(!out.succeeded);
    assert_eq!(out.deleted, 0);
    let kv = out.else_kv.expect("else kv");
    assert_eq!(kv.value, Bytes::from_static(b"current"));
    assert_eq!(kv.version, 1);
    assert!(kv.mod_revision <= out.revision);
}

#[tokio::test]
async fn test_tombstone_recreate() {
    let store = unique_store("recreate").await;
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
async fn test_counter_shards() {
    let store = unique_store("counter").await;
    store
        .cas_txn(put_txn(b"/registry/pods/a", b"x", 0))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(b"/registry/pods/b", b"y", 0))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(b"/registry/other/c", b"z", 0))
        .await
        .unwrap();

    let db = open_db().await;
    let tx = db.create_trx().unwrap();
    let (begin, stop) = store.layout.counter_range("pods");
    let opt = RangeOption {
        mode: StreamingMode::WantAll,
        ..RangeOption::from((begin, stop))
    };
    let kvs = tx.get_range(&opt, 1, true).await.unwrap();
    let mut sum = 0i64;
    let mut shards = 0;
    for kv in kvs.iter() {
        assert_eq!(kv.value().len(), 8);
        sum += i64::from_le_bytes(kv.value().try_into().unwrap());
        shards += 1;
    }
    assert!(shards == 1 || shards == 2);
    assert_eq!(sum, 2);
}

#[tokio::test]
async fn test_fast_path_count() {
    let store = unique_store("fast-path").await;
    let k1 = b"/registry/pods/a";
    let r1 = store.cas_txn(put_txn(k1, b"x", 0)).await.unwrap().revision;
    store
        .cas_txn(put_txn(b"/registry/pods/b", b"y", 0))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(b"/registry/other/c", b"z", 0))
        .await
        .unwrap();

    let res = store.range(pods_query(true, 0)).await.unwrap();
    assert_eq!(res.count, 2);
    assert!(res.kvs.is_empty());
    assert!(!res.more);

    let res = store.range(pods_query(true, 1)).await.unwrap();
    assert_eq!(res.count, 2);

    store.cas_txn(delete_txn(k1, r1)).await.unwrap();
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 1);

    let other = RangeQuery {
        start: Bytes::from_static(b"/registry/other/"),
        end: Some(Bytes::from_static(b"/registry/othes")),
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: true,
    };
    assert_eq!(store.range(other).await.unwrap().count, 1);
}

#[tokio::test]
async fn test_concurrent_cas() {
    let dir = format!("race-{}", random_tag());
    let s1 = shared_store(&dir).await;
    let s2 = shared_store(&dir).await;
    let key = b"/registry/pods/contended";
    let (a, b) = join!(
        s1.cas_txn(put_txn(key, b"a", 0)),
        s2.cas_txn(put_txn(key, b"b", 0))
    );
    let wins = [&a, &b]
        .into_iter()
        .map(|result| match result {
            Ok(outcome) => usize::from(outcome.succeeded),
            Err(Error::Fdb(e)) if e.code() == 1020 => 0,
            Err(e) => panic!("unexpected CAS error: {e}"),
        })
        .sum::<usize>();
    assert_eq!(wins, 1);
    let got = s1.range(point_query(key)).await.unwrap();
    assert_eq!(got.count, 1);
    let value = got.kvs[0].value.clone();
    assert!(value == Bytes::from_static(b"a") || value == Bytes::from_static(b"b"));
}

async fn conflict_write(
    runner: &FDB,
    key: Vec<u8>,
    barrier: Arc<Barrier>,
    value: &'static [u8],
) -> Result<((), Option<CommitVersion>), Error> {
    runner
        .write(|db, mut attempt| async move {
            let mut waited = false;
            loop {
                let tx = transaction(db, &mut attempt)?;
                if attempt.uncertain().is_some() {
                    return Err(Error::CommitUnknown);
                }
                let result = async {
                    let rv = tx.read_version().await?;
                    tx.get(&key, Read::Tracked).await?;
                    if !waited {
                        waited = true;
                        barrier.wait().await;
                    }
                    tx.set(&key, value);
                    Ok::<_, Error>(rv)
                }
                .await;
                let rv = match result {
                    Ok(rv) => rv,
                    Err(e) => {
                        retry(&attempt, e)?;
                        continue;
                    }
                };
                if let Some(cv) = commit(&mut attempt, tx, rv).await? {
                    return Ok(((), Some(cv)));
                }
            }
        })
        .await
}

#[tokio::test]
async fn test_fdb_conflict() {
    let store = unique_store("conflict").await;
    let key = store.layout.l_key(b"conflict");
    let barrier = Arc::new(Barrier::new(2));
    let (a, b) = join!(
        conflict_write(&store.runner, key.clone(), barrier.clone(), b"a"),
        conflict_write(&store.runner, key.clone(), barrier, b"b")
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let error = if let Err(e) = a { e } else { b.unwrap_err() };
    assert!(matches!(error, Error::Fdb(e) if e.code() == 1020));
    assert_eq!(error.to_status().code(), tonic::Code::Aborted);

    let db = open_db().await;
    let tx = db.create_trx().unwrap();
    let value = tx.get(&key, false).await.unwrap().unwrap();
    assert!(value.as_ref() == b"a" || value.as_ref() == b"b");
}

#[tokio::test]
async fn test_fdb_read_error() {
    let store = unique_store("fdb-read-error").await;
    let error = store
        .runner
        .read(|tx| async move { tx.get(b"\xff\x01invalid", Read::Tracked).await })
        .await
        .unwrap_err();
    assert_eq!(error.code(), 2004);
}

#[tokio::test]
async fn test_pagination() {
    let store = unique_store("paging").await;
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
        page.start = cursor;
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
        cursor = crate::layout::continue_key(&collected.last().unwrap().key);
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
    let store = unique_store("large").await;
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
    let store = unique_store("deep-history").await;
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
    let store = unique_store("history").await;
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
    let store = unique_store("compact").await;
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
async fn test_compact_recovery() {
    let store = unique_store("compact-recovery").await;
    let revision = store
        .cas_txn(put_txn(b"/registry/pods/one", b"v", 0))
        .await
        .unwrap()
        .revision;
    let head = store.compact(revision).await.unwrap();
    let req_id = marker_id(&store, Meta::CompactRequest).await;
    let marker_key = store.layout.m_key(Meta::CompactRequest);
    let db = open_db().await;
    let tx = Tx::new(db.create_trx().unwrap());
    match resolve_compact(&tx, &store, revision, &req_id, &marker_key).await {
        Ok(Some(current)) => assert_eq!(current, head),
        _ => panic!("compact recovery failed"),
    }

    let later = store
        .cas_txn(put_txn(b"/registry/pods/two", b"v", 0))
        .await
        .unwrap()
        .revision;
    store.compact(later).await.unwrap();
    let tx = Tx::new(db.create_trx().unwrap());
    assert!(matches!(
        resolve_compact(&tx, &store, revision, &req_id, &marker_key).await,
        Err(Error::CommitUnknown)
    ));
}

#[tokio::test]
async fn test_resolve_unknown() {
    let dir = format!("resolve-{}", random_tag());
    let store = shared_store(&dir).await;
    let key = b"/registry/pods/unknown";
    let key_bytes = Bytes::copy_from_slice(key);
    let db = open_db().await;

    let tx = db.create_trx().unwrap();
    let attempt_rv = tx.get_read_version().await.unwrap();
    drop(tx);

    let req_id = [0xA1u8; 16];
    let out = store
        .cas_txn_with_req_id(put_txn(key, b"first", 0), req_id)
        .await
        .unwrap();
    assert!(out.succeeded);
    let rev1 = out.revision;

    let tx = Tx::new(db.create_trx().unwrap());
    match resolve_unknown(
        &tx,
        &store.layout,
        store.codec,
        &key_bytes,
        &req_id,
        attempt_rv,
    )
    .await
    .unwrap()
    {
        Some(vs) => assert_eq!(store.codec.from_commit(vs), rev1),
        other => panic!("expected committed, got {other:?}"),
    }

    let overwriter = [0xB2u8; 16];
    store
        .cas_txn_with_req_id(put_txn(key, b"second", rev1), overwriter)
        .await
        .unwrap();

    let tx = Tx::new(db.create_trx().unwrap());
    match resolve_unknown(
        &tx,
        &store.layout,
        store.codec,
        &key_bytes,
        &req_id,
        attempt_rv,
    )
    .await
    .unwrap()
    {
        Some(vs) => assert_eq!(store.codec.from_commit(vs), rev1),
        other => panic!("expected committed via V scan, got {other:?}"),
    }

    let tx = Tx::new(db.create_trx().unwrap());
    match resolve_unknown(
        &tx,
        &store.layout,
        store.codec,
        &key_bytes,
        &[0x99u8; 16],
        attempt_rv,
    )
    .await
    .unwrap()
    {
        None => {}
        other => panic!("expected not committed, got {other:?}"),
    }
}

#[tokio::test]
async fn test_value_chunking() {
    let store = unique_store("chunks").await;
    let key = b"/registry/pods/big";
    let len = CHUNK_SIZE * 8 + 3;
    let mut value = Vec::with_capacity(len);
    for i in 0..len {
        value.push((i % 251) as u8);
    }
    store.cas_txn(put_txn(key, &value, 0)).await.unwrap();
    let got = store.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value.to_vec(), value);

    let empty_key = b"/registry/pods/empty";
    store.cas_txn(put_txn(empty_key, b"", 0)).await.unwrap();
    let got = store.range(point_query(empty_key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::new());
    assert_eq!(got.kvs[0].version, 1);
}

#[tokio::test]
async fn test_two_instances() {
    let dir = format!("cross-{}", random_tag());
    let s1 = shared_store(&dir).await;
    let s2 = shared_store(&dir).await;
    let key = b"/registry/pods/shared";
    s1.cas_txn(put_txn(key, b"from-1", 0)).await.unwrap();
    let got = s2.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::from_static(b"from-1"));
    let rev = got.kvs[0].mod_revision;
    let out = s2.cas_txn(put_txn(key, b"from-2", rev)).await.unwrap();
    assert!(out.succeeded);
    let got = s1.range(point_query(key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::from_static(b"from-2"));
}
