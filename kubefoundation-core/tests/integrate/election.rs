use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::compare::{CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::kv_server::Kv;
use kubefoundation_proto::etcdserverpb::lease_server::Lease;
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::{
    Compare as ProtoCompare, LeaseGrantRequest, PutRequest, RequestOp, TxnRequest,
};
use tonic::Request;

use super::*;
use crate::backend::BackendConfig;
use crate::cluster_meta::{self, ClusterDb};
use crate::config::{ElectionConfig, LeaseConfig, MvccConfig};
use crate::fdb::TxBudget;
use crate::layout::{LEADER_STATE_ACTIVE, Layout, LeaderEpochRecord, LeaderHeartbeatRecord, Meta};
use crate::metrics::TxOp;
use crate::mvcc::ExpiredLease;
use crate::util::now_ms;
use crate::{Backend, Error, election};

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
async fn test_watch_create_fenced() {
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
async fn test_leader_fence_wait_lost() {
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
