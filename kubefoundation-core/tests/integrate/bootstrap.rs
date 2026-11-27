use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::kv_server::Kv;
use kubefoundation_proto::etcdserverpb::lease_server::Lease;
use kubefoundation_proto::etcdserverpb::{LeaseGrantRequest, RangeRequest};
use tokio::join;
use tonic::Request;

use super::*;
use crate::Error;
use crate::cluster_meta::{self};
use crate::layout::{Layout, Meta, encode_u64};
use crate::metrics::TxOp;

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
async fn test_maintenance_status_shutdown() {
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
