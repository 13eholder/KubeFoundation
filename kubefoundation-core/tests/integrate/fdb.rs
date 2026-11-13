use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use foundationdb::Database;
use foundationdb::api::NetworkAutoStop;
use tokio::join;

use crate::command::{CasTxn, Compare, Mutation, RangeQuery};
use crate::error::Error;
use crate::fdb::{FDB, Read};
use crate::layout::{CRecord, Layout, Meta, OP_DELETE, OP_PUT, V_HEADER_LEN, continue_key};
use crate::rev::CommitVersion;
use crate::store::Store;
use crate::store::compact::resolve_compact;
use crate::value::CHUNK_SIZE;

const CLUSTER_FILE: &str = "../var/fdb.cluster";

fn random_cluster() -> u64 {
    let mut b = [0u8; 8];
    getrandom::fill(&mut b).expect("getrandom");
    u64::from_le_bytes(b) | 1 << 63
}

fn fdb() -> FDB {
    static NET: OnceLock<Arc<NetworkAutoStop>> = OnceLock::new();
    let net = NET
        .get_or_init(|| Arc::new(unsafe { foundationdb::boot() }))
        .clone();
    let db = Database::new(Some(CLUSTER_FILE))
        .expect("var/fdb.cluster unreachable; run scripts/start-fdb.sh");
    FDB::new(db, net)
}

async fn new_store() -> Store {
    Store::bootstrap(fdb(), random_cluster())
        .await
        .expect("bootstrap")
}

async fn shared_store(cluster_id: u64) -> Store {
    Store::bootstrap(fdb(), cluster_id)
        .await
        .expect("bootstrap")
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

fn version_txn(key: &[u8], value: &[u8], version: i64) -> CasTxn {
    CasTxn {
        key: Bytes::copy_from_slice(key),
        compare: Compare::Version(version),
        then: Mutation::Put {
            value: Bytes::copy_from_slice(value),
        },
        get_on_failure: true,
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

async fn marker_id(store: &Store, meta: Meta) -> [u8; 16] {
    let tx = store.db.transaction().expect("transaction");
    let marker = tx
        .get(&store.layout.m_key(meta), Read::Tracked)
        .await
        .expect("marker read")
        .expect("marker present");
    marker[..16].try_into().expect("request id")
}

#[tokio::test]
async fn test_bootstrap_concurrent() {
    let cluster_id = random_cluster();
    let (a, b, c) = join!(
        Store::bootstrap(fdb(), cluster_id),
        Store::bootstrap(fdb(), cluster_id),
        Store::bootstrap(fdb(), cluster_id)
    );
    let stores = [a, b, c].map(|result| result.expect("bootstrap"));
    let mut ids: Vec<_> = stores.iter().map(Store::member_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3]);
    assert!(stores.iter().all(|store| store.cluster_id() == cluster_id));
    assert!(
        stores
            .iter()
            .all(|store| store.codec.base() == stores[0].codec.base())
    );
}

#[tokio::test]
async fn test_bootstrap_member_seq() {
    let cluster_id = random_cluster();
    let first = shared_store(cluster_id).await;
    let second = shared_store(cluster_id).await;
    assert_eq!(first.member_id(), 1);
    assert_eq!(second.member_id(), 2);
    assert_eq!(first.codec.base(), second.codec.base());
    assert_eq!(second.cluster_id(), cluster_id);
}

#[tokio::test]
async fn test_bootstrap_schema_mismatch() {
    let cluster_id = random_cluster();
    let store = shared_store(cluster_id).await;
    let tx = store.db.transaction().expect("transaction");
    tx.set(&store.layout.m_key(Meta::Schema), &0u64.to_le_bytes());
    tx.commit().await.expect("schema overwrite");
    let error = Store::bootstrap(fdb(), cluster_id)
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

    let tx = store.db.transaction().expect("transaction");
    let rows = tx
        .range(store.layout.c_all_range(), None, false)
        .await
        .expect("change rows");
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
    let store = new_store().await;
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
    assert_eq!(out.else_kv.unwrap().value, Bytes::from_static(b"b"));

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
async fn test_counter_shards() {
    let store = new_store().await;
    let keys: [&[u8]; 3] = [
        b"/registry/pods/a",
        b"/registry/pods/b",
        b"/registry/other/c",
    ];
    for key in keys {
        store.cas_txn(put_txn(key, b"x", 0)).await.unwrap();
    }

    let pods = store.layout.counter_range("pods");
    let rows = store
        .db
        .read(|tx| {
            let bounds = pods.clone();
            async move { tx.range(bounds, None, false).await }
        })
        .await
        .unwrap();
    let total: i64 = rows
        .iter()
        .map(|row| Layout::decode_counter(row.value()).unwrap())
        .sum();
    assert_eq!(total, 2);

    let other = store.layout.counter_range("other");
    let rows = store
        .db
        .read(|tx| {
            let bounds = other.clone();
            async move { tx.range(bounds, None, false).await }
        })
        .await
        .unwrap();
    let total: i64 = rows
        .iter()
        .map(|row| Layout::decode_counter(row.value()).unwrap())
        .sum();
    assert_eq!(total, 1);
}

#[tokio::test]
async fn test_fast_path_count() {
    let store = new_store().await;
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

    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 2);

    store.cas_txn(delete_txn(k1, r1)).await.unwrap();
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 1);

    let other = RangeQuery {
        start: Bytes::from_static(b"/registry/other/"),
        end: Some(Bytes::from_static(b"/registry/other0")),
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: true,
    };
    assert_eq!(store.range(other).await.unwrap().count, 1);
}

#[tokio::test]
async fn test_concurrent_cas() {
    let cluster_id = random_cluster();
    let s1 = shared_store(cluster_id).await;
    let s2 = shared_store(cluster_id).await;
    let key = b"/registry/pods/contended";
    let (a, b) = join!(
        s1.cas_txn(put_txn(key, b"a", 0)),
        s2.cas_txn(put_txn(key, b"b", 0))
    );
    let wins: usize = [a, b]
        .iter()
        .map(|result| usize::from(matches!(result, Ok(outcome) if outcome.succeeded)))
        .sum();
    assert_eq!(wins, 1);
    let got = s1.range(point_query(key)).await.unwrap();
    assert_eq!(got.count, 1);
    let value = got.kvs[0].value.clone();
    assert!(value == Bytes::from_static(b"a") || value == Bytes::from_static(b"b"));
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
async fn test_compact_recovery() {
    let store = new_store().await;
    let revision = store
        .cas_txn(put_txn(b"/registry/pods/one", b"v", 0))
        .await
        .unwrap()
        .revision;
    let head = store.compact(revision).await.unwrap();
    let req_id = marker_id(&store, Meta::CompactRequest).await;
    let marker_key = store.layout.m_key(Meta::CompactRequest);
    let tx = store.db.transaction().expect("transaction");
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
    let tx = store.db.transaction().expect("transaction");
    assert!(matches!(
        resolve_compact(&tx, &store, revision, &req_id, &marker_key).await,
        Err(Error::CommitUnknown)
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

    let cv = store.codec.versionstamp(out.revision);
    let tx = store.db.transaction().expect("transaction");
    let header = tx
        .get(&store.layout.v_key(key, cv, 0), Read::Tracked)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.len(), V_HEADER_LEN);
    let first = tx
        .get(&store.layout.v_key(key, cv, 1), Read::Tracked)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.len(), CHUNK_SIZE);
    let last = tx
        .get(&store.layout.v_key(key, cv, 9), Read::Tracked)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(last.len(), 3);
    assert!(
        tx.get(&store.layout.v_key(key, cv, 10), Read::Tracked)
            .await
            .unwrap()
            .is_none()
    );

    let empty_key = b"/registry/pods/empty";
    let out = store.cas_txn(put_txn(empty_key, b"", 0)).await.unwrap();
    let got = store.range(point_query(empty_key)).await.unwrap();
    assert_eq!(got.kvs[0].value, Bytes::new());
    assert_eq!(got.kvs[0].version, 1);
    let cv = store.codec.versionstamp(out.revision);
    let tx = store.db.transaction().expect("transaction");
    let header = tx
        .get(&store.layout.v_key(empty_key, cv, 0), Read::Tracked)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.len(), V_HEADER_LEN);
    assert!(
        tx.get(&store.layout.v_key(empty_key, cv, 1), Read::Tracked)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_two_instances() {
    let cluster_id = random_cluster();
    let s1 = shared_store(cluster_id).await;
    let s2 = shared_store(cluster_id).await;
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

#[tokio::test]
async fn test_fdb_read_error() {
    let store = new_store().await;
    let error = store
        .db
        .read(|tx| async move { tx.get(b"\xff\x01invalid", Read::Tracked).await })
        .await
        .unwrap_err();
    assert_eq!(error.code(), 2004);
}
