// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use futures::future::join_all;
use kubefoundation_core::ClusterSession;
use std::time::Duration;
use tokio::sync::watch;
use tonic::{Code, Status};

use crate::{Control, TestServer, bounded, random_cluster, test_config};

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
    let cfg = test_config(random_cluster());
    let sessions = bounded(
        "concurrent bootstrap",
        join_all((0..3).map(|_| ClusterSession::open(&cfg))),
    )
    .await;
    let (stop_tx, stop_rx) = watch::channel(false);
    let campaigns = sessions.into_iter().map(|session| {
        let mut pending = Box::pin(session.unwrap().campaign(stop_rx.clone()));
        let stop = &stop_tx;
        async move {
            assert!(futures::poll!(&mut pending).is_pending());
            let result = pending.await.unwrap();
            if result.is_some() {
                stop.send_replace(true);
            }
            result
        }
    });

    let results = bounded("bootstrap election", join_all(campaigns)).await;

    let mut leaders = results.into_iter().flatten();
    let winner = leaders.next().expect("no leader");
    assert!(leaders.next().is_none());
    let server = TestServer::from_backend(winner, &cfg).await;
    assert_eq!(server.status().await.unwrap().raft_term, 1);
    server.shutdown().await;
}

fn election_config() -> kubefoundation_core::Config {
    let mut cfg = test_config(random_cluster());
    cfg.election.lease_ms = 1500;
    cfg.election.renew_interval_ms = 300;
    cfg.election.self_fence_ms = 1200;
    cfg
}

#[tokio::test]
async fn test_standby_takeover() {
    let cfg = election_config();

    let first = TestServer::start_with_config(cfg.clone()).await;
    let first_status = first.status().await.unwrap();
    let first_header = first_status.header.unwrap();
    let first_term = first_header.raft_term;
    assert_eq!(first_term, 1);
    assert_eq!(first_status.leader, first_header.member_id);
    assert_eq!(first_status.raft_term, first_term);

    let r1 = first.cas_create(b"/registry/pods/p1", b"v1").await.unwrap();

    let (_stop_tx, stop_rx) = watch::channel(false);
    let second_session = bounded("standby open", ClusterSession::open(&cfg))
        .await
        .unwrap();
    let mut standby = Box::pin(second_session.campaign(stop_rx));
    assert!(futures::poll!(&mut standby).is_pending());
    let renewals = async {
        let mut ticks =
            tokio::time::interval(Duration::from_millis(cfg.election.renew_interval_ms));
        for _ in 0..=(cfg.election.lease_ms / cfg.election.renew_interval_ms) + 1 {
            ticks.tick().await;
            assert_eq!(first.status().await.unwrap().raft_term, first_term);
        }
        first
            .cas_create(b"/registry/pods/renewed", b"v")
            .await
            .unwrap();
    };
    tokio::select! {
        biased;
        _ = &mut standby => panic!("standby took over during active renewals"),
        () = bounded("renewals",renewals) => (),
    }

    first.shutdown().await;
    let second_backend = bounded("standby takeover", standby).await.unwrap().unwrap();
    let second = TestServer::from_backend(second_backend, &cfg).await;
    let second_status = second.status().await.unwrap();
    let second_term = second_status.header.unwrap().raft_term;
    assert!(second_term > first_term);

    let (_, kv) = second.get(b"/registry/pods/p1", 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(kv.value, b"v1".as_slice());
    assert_eq!(kv.mod_revision, r1);
    assert_eq!(
        second
            .get(b"/registry/pods/renewed", 0)
            .await
            .unwrap()
            .1
            .unwrap()
            .value,
        b"v".as_slice()
    );

    second.shutdown().await;
}

const KEY: &[u8] = b"/registry/pods/f1";

async fn takeover() -> (TestServer, TestServer, i64, i64) {
    let cfg = election_config();
    let old = TestServer::start_with_config(cfg.clone()).await;
    let original = old.cas_create(KEY, b"v1").await.unwrap();
    old.command(Control::StopBackend).await;
    let current = TestServer::start_with_config(cfg).await;
    assert!(current.status().await.unwrap().raft_term > 1);
    let live = current.cas_update(KEY, original, b"live", 0).await.unwrap();
    assert!(live.succeeded);
    let revision = live.header.unwrap().revision;
    assert!(revision > original);
    (old, current, original, revision)
}

async fn assert_fenced(old: TestServer, current: TestServer, error: Status) {
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "etcdserver: leader changed");
    assert_eq!(
        current.get(KEY, 0).await.unwrap().1.unwrap().value,
        b"live".as_slice()
    );
    old.shutdown().await;
    current.shutdown().await;
}

#[tokio::test]
async fn test_deposed_leader_range() {
    let (old, current, _, _) = takeover().await;

    let error = old.get(KEY, 0).await.unwrap_err();

    assert_fenced(old, current, error).await;
}

#[tokio::test]
async fn test_deposed_leader_status() {
    let (old, current, _, _) = takeover().await;

    let error = old.status().await.unwrap_err();

    assert_fenced(old, current, error).await;
}

#[tokio::test]
async fn test_deposed_leader_cas() {
    let (old, current, _, _) = takeover().await;
    let key = b"/registry/pods/f2";

    let error = old.cas_create(key, b"stale").await.unwrap_err();

    assert!(current.get(key, 0).await.unwrap().1.is_none());
    assert_fenced(old, current, error).await;
}

#[tokio::test]
async fn test_deposed_leader_compact() {
    let (old, current, original, revision) = takeover().await;

    let error = old.compact(revision, false).await.unwrap_err();

    assert_eq!(
        current.get(KEY, original).await.unwrap().1.unwrap().value,
        b"v1".as_slice()
    );
    assert_fenced(old, current, error).await;
}

#[tokio::test]
async fn test_deposed_leader_lease_grant() {
    let (old, current, _, _) = takeover().await;

    let error = old.grant(5).await.unwrap_err();

    assert_fenced(old, current, error).await;
}

#[tokio::test]
async fn test_deposed_leader_watch_drain() {
    let (old, current, _, _) = takeover().await;

    let error = old.try_watch(old.channel.clone()).await.unwrap_err();

    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "etcdserver: no leader");
    old.shutdown().await;
    current.shutdown().await;
}

#[tokio::test]
async fn test_admin_health_before_election() {
    let cfg = test_config(random_cluster());
    let session = bounded("probe open", ClusterSession::open(&cfg))
        .await
        .unwrap();
    let probe = session.admin_probe();

    bounded("health check", probe.health_check()).await.unwrap();
}

#[tokio::test]
async fn test_backend_restart() {
    let cluster_id = random_cluster();
    let cfg = test_config(cluster_id);
    let server = TestServer::start_with_config(cfg.clone()).await;
    let r1 = server
        .cas_create(b"/registry/pods/persist", b"v1")
        .await
        .unwrap();
    let status = server.status().await.unwrap();
    let header = status.header.unwrap();
    assert_eq!(header.cluster_id, cluster_id);
    assert!(header.revision >= r1);
    assert_eq!(status.version, "3.6.5");
    assert!(status.errors.is_empty());
    assert!(status.db_size >= 0);
    assert_eq!(status.raft_index, header.revision as u64);
    assert_eq!(status.raft_term, header.raft_term);
    assert_eq!(status.leader, header.member_id);

    server.shutdown().await;

    let restarted = TestServer::start_with_config(cfg).await;
    let (_, kv) = restarted.get(b"/registry/pods/persist", 0).await.unwrap();
    let kv = kv.unwrap();
    assert_eq!(kv.value, b"v1".as_slice());
    assert_eq!(kv.mod_revision, r1);

    let status2 = restarted.status().await.unwrap();
    let next = status2.header.unwrap();
    assert_eq!(next.cluster_id, cluster_id);
    assert!(next.raft_term > header.raft_term);
    assert!(next.revision >= header.revision);

    restarted.shutdown().await;
}
