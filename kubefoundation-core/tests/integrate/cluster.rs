// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use kubefoundation_core::{ClusterSession, Error};
use tokio::sync::watch;
use tonic::Code;

use crate::{TestServer, random_cluster, recv_watch, test_config, watch_create};

#[tokio::test]
async fn test_cluster_isolation() {
    let a = TestServer::start().await;
    let b = TestServer::start().await;

    a.cas_create(b"/registry/pods/a", b"v1").await.unwrap();
    assert_eq!(
        a.get(b"/registry/pods/a", 0)
            .await
            .unwrap()
            .1
            .unwrap()
            .value,
        b"v1".as_slice()
    );
    assert!(b.get(b"/registry/pods/a", 0).await.unwrap().1.is_none());

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn test_bootstrap_concurrent() {
    let cluster_id = random_cluster();
    let cfg = test_config(cluster_id);
    let (stop_tx, stop_rx) = watch::channel(false);

    let mut handles = Vec::new();
    for _ in 0..3 {
        let c = cfg.clone();
        let rx = stop_rx.clone();
        handles.push(tokio::spawn(async move {
            let session = ClusterSession::open(&c).await.unwrap();
            session.campaign(rx).await
        }));
    }

    let (idx, winner) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            for (i, h) in handles.iter_mut().enumerate() {
                if h.is_finished() {
                    let res = h.await.unwrap().unwrap().unwrap();
                    return (i, res);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(80)).await;
    for (i, h) in handles.iter().enumerate() {
        if i != idx {
            assert!(!h.is_finished());
        }
    }

    let _ = stop_tx.send(true);
    for (i, h) in handles.into_iter().enumerate() {
        if i != idx {
            assert!(h.await.unwrap().unwrap().is_none());
        }
    }
    winner.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_two_instances_failover() {
    let cluster_id = random_cluster();
    let mut cfg = test_config(cluster_id);
    cfg.election.lease_ms = 600;
    cfg.election.renew_interval_ms = 150;
    cfg.election.self_fence_ms = 450;

    let first = TestServer::start_with_config(cfg.clone()).await;
    let first_status = first.status().await.unwrap();
    let first_header = first_status.header.unwrap();
    let first_term = first_header.raft_term;
    assert_eq!(first_term, 1);
    assert_eq!(first_status.leader, first_header.member_id);
    assert_eq!(first_status.raft_term, first_term);

    let r1 = first.cas_create(b"/registry/pods/p1", b"v1").await.unwrap();

    let (_stop_tx, stop_rx) = watch::channel(false);
    let second_session = ClusterSession::open(&cfg).await.unwrap();
    let standby = tokio::spawn(async move { second_session.campaign(stop_rx).await });

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!standby.is_finished());

    first.shutdown().await;

    let second_backend = tokio::time::timeout(Duration::from_secs(5), standby)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap();
    let second = TestServer::from_backend(second_backend).await;
    let second_status = second.status().await.unwrap();
    let second_term = second_status.header.unwrap().raft_term;
    assert!(second_term > first_term);

    let (_, kv) = second.get(b"/registry/pods/p1", 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(kv.value, b"v1".as_slice());
    assert_eq!(kv.mod_revision, r1);

    second.shutdown().await;
}

#[tokio::test]
async fn test_election_lease_expiry_and_fencing() {
    let cluster_id = random_cluster();
    let mut cfg = test_config(cluster_id);
    cfg.election.lease_ms = 450;
    cfg.election.renew_interval_ms = 100;
    cfg.election.self_fence_ms = 300;

    let first_session = ClusterSession::open(&cfg).await.unwrap();
    let (_stop1, stop_rx1) = watch::channel(false);
    let first_backend = first_session.campaign(stop_rx1).await.unwrap().unwrap();
    let first = TestServer::from_backend(first_backend).await;
    let r1 = first.cas_create(b"/registry/pods/f1", b"v1").await.unwrap();

    let (_stop2, stop_rx2) = watch::channel(false);
    let second_session = ClusterSession::open(&cfg).await.unwrap();
    let first_backend_ref = first;
    let old_kv = first_backend_ref.kv();
    let old_lease = first_backend_ref.lease();
    let old_endpoint = first_backend_ref.endpoint.clone();

    first_backend_ref
        .control
        .send(crate::Control::StopBackend)
        .unwrap();

    let second_backend =
        tokio::time::timeout(Duration::from_secs(5), second_session.campaign(stop_rx2))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    let second = TestServer::from_backend(second_backend).await;

    let mut old_kv_client = old_kv;
    let range_err = old_kv_client
        .range(kubefoundation_proto::etcdserverpb::RangeRequest {
            key: bytes::Bytes::from_static(b"/registry/pods/f1"),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(range_err.code(), Code::Unavailable);

    let status_err = first_backend_ref.status().await.unwrap_err();
    assert_eq!(status_err.code(), Code::Unavailable);

    let cas_err = old_kv_client
        .txn(kubefoundation_proto::etcdserverpb::TxnRequest {
            compare: vec![kubefoundation_proto::etcdserverpb::Compare {
                result: kubefoundation_proto::etcdserverpb::compare::CompareResult::Equal as i32,
                target: kubefoundation_proto::etcdserverpb::compare::CompareTarget::Mod as i32,
                key: bytes::Bytes::from_static(b"/registry/pods/f2"),
                target_union: Some(
                    kubefoundation_proto::etcdserverpb::compare::TargetUnion::ModRevision(0),
                ),
                range_end: bytes::Bytes::new(),
            }],
            success: vec![kubefoundation_proto::etcdserverpb::RequestOp {
                request: Some(
                    kubefoundation_proto::etcdserverpb::request_op::Request::RequestPut(
                        kubefoundation_proto::etcdserverpb::PutRequest {
                            key: bytes::Bytes::from_static(b"/registry/pods/f2"),
                            value: bytes::Bytes::from_static(b"stale"),
                            ..Default::default()
                        },
                    ),
                ),
            }],
            failure: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(cas_err.code(), Code::Unavailable);

    let compact_err = old_kv_client
        .compact(kubefoundation_proto::etcdserverpb::CompactionRequest {
            revision: r1,
            physical: false,
        })
        .await
        .unwrap_err();
    assert_eq!(compact_err.code(), Code::Unavailable);

    let mut old_lease_client = old_lease;
    let grant_err = old_lease_client
        .lease_grant(kubefoundation_proto::etcdserverpb::LeaseGrantRequest { ttl: 5, id: 0 })
        .await
        .unwrap_err();
    assert_eq!(grant_err.code(), Code::Unavailable);

    let mut old_watch =
        kubefoundation_proto::etcdserverpb::watch_client::WatchClient::connect(old_endpoint)
            .await
            .unwrap();
    let (wtx, wrx) = tokio::sync::mpsc::channel(4);
    let input = futures::stream::unfold(wrx, |mut rx| async { rx.recv().await.map(|m| (m, rx)) });
    let mut req = tonic::Request::new(input);
    req.metadata_mut()
        .insert("hasleader", "true".parse().unwrap());
    let watch_err = match old_watch.watch(req).await {
        Err(status) => status,
        Ok(resp) => {
            let mut stream = resp.into_inner();
            wtx.send(watch_create(
                b"/registry/pods/",
                b"/registry/pods0",
                0,
                false,
            ))
            .await
            .unwrap();
            tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .unwrap()
                .unwrap_err()
        }
    };
    assert_eq!(watch_err.code(), Code::Unavailable);

    let second_rev = second
        .cas_create(b"/registry/pods/f2", b"live")
        .await
        .unwrap();
    assert!(second_rev > r1);
    let (_, kv) = second.get(b"/registry/pods/f2", 0).await.unwrap();
    assert_eq!(kv.unwrap().value, b"live".as_slice());

    first_backend_ref.shutdown().await;
    second.shutdown().await;
}

#[tokio::test]
async fn test_backend_restart_and_admin_probe() {
    let cluster_id = random_cluster();
    let cfg = test_config(cluster_id);

    let session = ClusterSession::open(&cfg).await.unwrap();
    let probe = session.admin_probe();
    probe.health_check().await.unwrap();

    let (_stop_tx, stop_rx) = watch::channel(false);
    let backend = session.campaign(stop_rx).await.unwrap().unwrap();
    let server = TestServer::from_backend(backend).await;

    let status = server.status().await.unwrap();
    assert_eq!(status.header.unwrap().cluster_id, cluster_id);
    assert!(status.db_size >= 0);

    let r1 = server
        .cas_create(b"/registry/pods/persist", b"v1")
        .await
        .unwrap();
    let (wtx, mut wrx) = server.watch_stream().await;
    wtx.send(watch_create(b"/registry/pods/persist", b"", 0, false))
        .await
        .unwrap();
    let created = recv_watch(&mut wrx).await;
    assert!(created.created);

    server.shutdown().await;

    let restarted = TestServer::start_with_config(cfg).await;
    let (_, kv) = restarted.get(b"/registry/pods/persist", 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(kv.value, b"v1".as_slice());
    assert_eq!(kv.mod_revision, r1);

    let status2 = restarted.status().await.unwrap();
    assert!(status2.header.unwrap().raft_term >= 2);
    assert!(matches!(
        ClusterSession::open(&{
            let mut bad = test_config(cluster_id);
            bad.cluster_id = 0;
            bad
        })
        .await,
        Err(Error::Invalid(_))
    ));

    restarted.shutdown().await;
}
