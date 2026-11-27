use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_client::WatchClient;
use tokio::sync::{mpsc, watch};
use tonic::{Code, Request};

use super::super::{
    await_reclaimed, bootstrap_backend, fdb, new_store, put_txn, random_cluster, step_down_store,
};
use super::*;
use crate::command::{EventType, KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::mvcc::Mvcc;
use crate::watcher::{StreamMsg, Watcher};

#[tokio::test]
async fn test_watch_barrier_stall_sweep() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            publish_stall_ms: 40,
            ..WatchConfig::default()
        },
    )
    .await;
    let (session, mut receiver) = watcher.stream_with_capacity(16).split();
    let key = b"/registry/pods/barrier-recover";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: id,
        revision,
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected created")
    };

    let slow_guard = store.commit_tracker().register_inflight(revision + 1);
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let runtime = Arc::clone(&watcher);
    let publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });

    let StreamMsg::Event { events, .. } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected stalled sweep to publish r1");
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, r1);
    assert_eq!(events[0].kv.value.as_ref(), b"v1");

    let tx = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    let mut mtxn = store.new_txn(&tx);
    assert!(matches!(
        store
            .prepare_cas(&mut mtxn, &put_txn(key, b"v2-unknown", r1))
            .await
            .unwrap(),
        crate::fdb::WriteStep::Commit(_)
    ));
    drop(mtxn);
    tx.commit().await.unwrap();

    drop(slow_guard);

    let StreamMsg::Event {
        watch_id: ev_id,
        events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected barrier sweep to publish v2-unknown");
    };
    assert_eq!(ev_id, id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.value.as_ref(), b"v2-unknown");
    assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
    assert!(store.commit_tracker().dirty_reason().is_none());
    publisher.abort();
}

#[tokio::test]
async fn test_watch_value_cache_compact_split() {
    let server = Server::start_with_watch(WatchConfig {
        publish_batch_ms: 30,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/cache-compact-split";
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let live_created = receive(&mut output).await;
    assert!(live_created.created);

    let r1 = server
        .store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = server
        .store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let r3 = server
        .store
        .cas_txn(crate::command::CasTxn {
            key: Bytes::from_static(key),
            compare: crate::command::Compare::Mod(r2),
            then: crate::command::Mutation::Delete,
            get_on_failure: false,
        })
        .await
        .unwrap()
        .revision;
    let r4 = server
        .store
        .cas_txn(put_txn(key, b"v4", 0))
        .await
        .unwrap()
        .revision;

    let mut seen = Vec::new();
    while seen.len() < 4 {
        let msg = receive(&mut output).await;
        for ev in msg.events {
            seen.push(ev);
        }
    }
    assert_eq!(seen[0].kv.as_ref().unwrap().mod_revision, r1);
    assert!(seen[0].prev_kv.is_none());
    assert_eq!(seen[1].kv.as_ref().unwrap().mod_revision, r2);
    assert_eq!(seen[1].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
    assert_eq!(seen[2].kv.as_ref().unwrap().mod_revision, r3);
    assert_eq!(
        seen[2].r#type,
        kubefoundation_proto::mvccpb::event::EventType::Delete as i32
    );
    assert_eq!(seen[2].prev_kv.as_ref().unwrap().value.as_ref(), b"v2");
    assert_eq!(seen[3].kv.as_ref().unwrap().mod_revision, r4);
    assert!(seen[3].prev_kv.is_none());

    sender.send(create(key, b"", r2)).await.unwrap();
    let recent_created = receive(&mut output).await;
    assert!(recent_created.created);
    let mut replayed = Vec::new();
    while replayed.len() < 3 {
        let msg = receive(&mut output).await;
        if msg.watch_id == recent_created.watch_id {
            replayed.extend(msg.events);
        }
    }
    assert_eq!(replayed[0].kv.as_ref().unwrap().mod_revision, r2);
    assert_eq!(replayed[1].kv.as_ref().unwrap().mod_revision, r3);
    assert_eq!(replayed[2].kv.as_ref().unwrap().mod_revision, r4);

    sender
        .send(create(key, b"", r4 + 1_000_000_000_000))
        .await
        .unwrap();
    let future_created = receive(&mut output).await;
    assert!(future_created.created);
    progress(&sender).await;
    let mut progress_msgs = Vec::new();
    loop {
        let msg = receive(&mut output).await;
        if msg.events.is_empty() && !msg.created && !msg.canceled {
            assert_ne!(msg.watch_id, -1);
            progress_msgs.push(msg.watch_id);
            if progress_msgs.len() >= 2 {
                break;
            }
        }
    }
    assert!(progress_msgs.contains(&live_created.watch_id));
    assert!(progress_msgs.contains(&recent_created.watch_id));
    assert!(!progress_msgs.contains(&future_created.watch_id));

    server.store.compact(r3).await.unwrap();
    sender.send(create(key, b"", r1)).await.unwrap();
    let expired_created = receive(&mut output).await;
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, expired_created.watch_id);
    assert_eq!(canceled.compact_revision, r3);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_publisher_compact_split() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(&store, stopped, WatchConfig::default()).await;

    let (expired_session, mut expired_rx) = watcher.stream_with_capacity(8).split();
    let key = b"/registry/pods/split-key";
    expired_session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = expired_rx.recv().await.unwrap().unwrap();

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
    let r3 = store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;

    let (live_session, mut live_rx) = watcher.stream_with_capacity(8).split();
    live_session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: r2,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: live_id, ..
    } = live_rx.recv().await.unwrap().unwrap()
    else {
        panic!("expected live created")
    };

    store.compact(r2).await.unwrap();

    let runtime = Arc::clone(&watcher);
    let publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });

    let StreamMsg::Canceled {
        compact_revision, ..
    } = tokio::time::timeout(Duration::from_secs(5), expired_rx.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected expired watcher canceled at compact_revision")
    };
    assert_eq!(compact_revision, r2);

    let mut received = Vec::new();
    while received.len() < 2 {
        if let StreamMsg::Event {
            watch_id: id,
            events,
            ..
        } = tokio::time::timeout(Duration::from_secs(5), live_rx.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            assert_eq!(id, live_id);
            received.extend(events);
        }
    }
    assert_eq!(received[0].kv.mod_revision, r2);
    assert_eq!(received[1].kv.mod_revision, r3);
    assert_eq!(received[1].prev_kv.as_ref().unwrap().value.as_ref(), b"v2");

    let attempt1_guard = store.commit_tracker().register_inflight(r3 + 1);
    let unknown_put = store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    drop(attempt1_guard);
    assert_eq!(
        store.commit_tracker().dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );
    let _ = store
        .cas_txn(put_txn(key, b"never", 999_999))
        .await
        .unwrap();

    let mut saw_v4 = false;
    while !saw_v4 {
        if let StreamMsg::Event { events, .. } =
            tokio::time::timeout(Duration::from_secs(5), live_rx.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
            && events.iter().any(|ev| ev.kv.mod_revision == unknown_put)
        {
            saw_v4 = true;
        }
    }
    publisher.abort();
}

#[test]
fn test_watch_buffer_lag_drain() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
        hydrate_ops: std::sync::atomic::AtomicU64::new(0),
        recent_hits: std::sync::atomic::AtomicU64::new(0),
        lagged_resyncs: std::sync::atomic::AtomicU64::new(0),
    });
    let recorder = LagRecorder(Arc::clone(&state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let cluster_id = random_cluster();
            let seed_store = super::shared_store(cluster_id).await;
            let mut revs = Vec::with_capacity(400);
            for i in 0..400usize {
                let key = format!("/registry/pods/lag-hydrate-{i:03}");
                let r1 = seed_store
                    .cas_txn(put_txn(key.as_bytes(), b"v1", 0))
                    .await
                    .unwrap()
                    .revision;
                revs.push((key, r1));
            }
            step_down_store(&seed_store).await.unwrap();
            drop(seed_store);

            let cluster = crate::cluster_meta::ClusterDb::open(fdb(), cluster_id)
                .await
                .unwrap();
            let (stop_tx, stop_rx) = watch::channel(false);
            let leadership = crate::election::campaign_until_leader(
                &cluster.db,
                &cluster.layout,
                crate::config::ElectionConfig::default(),
                stop_rx.clone(),
            )
            .await
            .unwrap()
            .unwrap();
            let watch_cfg = WatchConfig {
                prev_kv_cache_bytes: 0,
                metrics_interval_ms: 1,
                publish_batch_ms: 0,
                page_bytes: 1024,
                publish_buffer_bytes: 16 * 1024 * 1024,
                ..WatchConfig::default()
            };
            let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
            let commit_tracker = Arc::new(crate::commit::CommitTracker::new(
                initial_head,
                watch_cfg.publish_buffer_bytes,
            ));
            let store = Arc::new(Mvcc::open_leader(
                cluster,
                Arc::clone(&leadership.fence),
                crate::config::MvccConfig::default(),
                Arc::clone(&commit_tracker),
                compact,
            ));
            let watcher = Arc::new(Watcher::new(
                Arc::clone(&store),
                commit_tracker,
                initial_head,
                stop_rx,
                watch_cfg,
            ));

            let (session, mut receiver) = watcher.stream_with_capacity(64).split();
            session
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::From(Bytes::from_static(b"/registry/pods/lag-hydrate-")),
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = receiver.recv().await.unwrap().unwrap();

            let mut last_rev = 0;
            for (key, r1) in revs {
                last_rev = store
                    .cas_txn(put_txn(key.as_bytes(), b"v2", r1))
                    .await
                    .unwrap()
                    .revision;
            }
            tokio::time::sleep(Duration::from_millis(6)).await;

            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
            let mut seen = Vec::new();
            let mut draining_cutoff = None;
            while seen.len() < 400 {
                match tokio::time::timeout(Duration::from_secs(15), receiver.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                {
                    StreamMsg::Event { events, .. } => {
                        for ev in events {
                            assert_eq!(ev.prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
                            seen.push(ev.kv.mod_revision);
                        }
                        if seen.len() < 400 {
                            draining_cutoff = Some(std::time::Instant::now());
                        }
                    }
                    StreamMsg::Progress { .. } => {
                        panic!("unexpected empty progress ahead of batches")
                    }
                    StreamMsg::Created { .. } | StreamMsg::Canceled { .. } => {
                        panic!("unexpected stream msg")
                    }
                }
            }
            let tail = drain_events_until_progress(&session, &mut receiver, last_rev, false).await;
            assert!(tail.is_empty());
            assert!(seen.windows(2).all(|w| w[0] < w[1]));
            assert_eq!(*seen.last().unwrap(), last_rev);

            let mut zero_seen = false;
            for _ in 0..100 {
                if state.lags.lock().unwrap().last().copied().map(|(_, v)| v) == Some(0.0) {
                    zero_seen = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let _ = stop_tx.send(true);
            let _ = publisher.await;

            let cutoff = draining_cutoff.unwrap();
            let lags = state.lags.lock().unwrap();
            let during_drain: Vec<f64> = lags
                .iter()
                .filter(|(ts, v)| *ts <= cutoff && *v > 0.0)
                .map(|(_, v)| *v)
                .collect();
            assert!(
                during_drain.len() >= 2,
                "expected multiple positive lags during draining hydration: {lags:?}"
            );
            assert!(zero_seen, "expected zero buffer lag after drain: {lags:?}");
            assert_eq!(
                state.hydrate_ops.load(std::sync::atomic::Ordering::Relaxed),
                0,
                "expected cas_txn inline prev_kv to avoid watch_hydrate ops"
            );
        });
    });
}

#[tokio::test]
async fn test_watch_buffer_offload() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig {
        publish_buffer_bytes: 512,
        page_bytes: 1024 * 1024,
        publish_stall_ms: 40,
        metrics_interval_ms: 20,
        ..WatchConfig::default()
    })
    .await;

    let (session, mut receiver) = watcher.stream_with_capacity(32).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/offload/")),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = receiver.recv().await.unwrap().unwrap();

    let payload = vec![b'x'; 256];
    let late_key = b"/registry/pods/offload/late";
    let base = store.current_revision().await.unwrap();
    let late_guard = store.commit_tracker().register_inflight(base + 1);
    let late_txn = put_txn(late_key, b"late-val", 0);
    let rev_late = match store
        .cluster
        .db
        .write_stamped(
            crate::metrics::TxOp::TxnCas,
            crate::fdb::WritePolicy::AtMostOnce,
            crate::fdb::TxBudget::Op,
            &(&store, &late_txn),
            |tx, &(mvcc, txn)| {
                Box::pin(async move {
                    let mut mtxn = mvcc.new_txn(tx);
                    mvcc.prepare_cas(&mut mtxn, txn).await
                })
            },
        )
        .await
        .unwrap()
    {
        crate::fdb::StampedWrite::Committed { commit, .. } => {
            store.cluster.codec.to_revision(commit)
        }
        crate::fdb::StampedWrite::Done(_) => panic!("unexpected Done for late write"),
    };
    let late_batch = crate::commit::CommitBatch::for_test(
        rev_late,
        tokio::time::Instant::now(),
        0,
        vec![crate::commit::PendingEvent {
            event: crate::command::Event {
                kind: EventType::Put,
                kv: crate::command::KeyValue {
                    key: Bytes::from_static(late_key),
                    create_revision: rev_late,
                    mod_revision: rev_late,
                    version: 1,
                    value: Bytes::from_static(b"late-val"),
                    lease: 0,
                },
                prev_kv: None,
            },
            prev: None,
        }],
    );

    let mut expected = vec![rev_late];
    for i in 0..8usize {
        let key = format!("/registry/pods/offload/k{i}");
        let rev = tokio::time::timeout(
            Duration::from_secs(2),
            store.cas_txn(put_txn(key.as_bytes(), &payload, 0)),
        )
        .await
        .unwrap()
        .unwrap()
        .revision;
        expected.push(rev);
    }
    assert!(watcher.head() < rev_late);
    assert_eq!(
        store.commit_tracker().dirty_reason(),
        Some(crate::commit::DirtyReason::BufferOffload)
    );

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let mut received = Vec::new();
    while received.len() < expected.len() {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { events, .. } => {
                received.extend(events.into_iter().map(|e| e.kv.mod_revision));
            }
            StreamMsg::Canceled { .. } => panic!("unexpected false Compacted"),
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    assert_eq!(received, expected);

    late_guard.complete(rev_late, late_batch);
    let r_tail = store
        .cas_txn(put_txn(b"/registry/pods/offload/tail", b"tail", 0))
        .await
        .unwrap()
        .revision;
    let tail_events = drain_events_until_progress(&session, &mut receiver, r_tail, false).await;
    assert_eq!(
        tail_events
            .into_iter()
            .map(|e| e.kv.mod_revision)
            .collect::<Vec<_>>(),
        vec![r_tail]
    );
    assert_eq!(store.commit_tracker().metrics_snapshot().0, 0);
    publisher.abort();
}

#[test]
fn test_watch_compact_during_hydrate() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
        hydrate_ops: std::sync::atomic::AtomicU64::new(0),
        recent_hits: std::sync::atomic::AtomicU64::new(0),
        lagged_resyncs: std::sync::atomic::AtomicU64::new(0),
    });
    let recorder = LagRecorder(Arc::clone(&state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let cluster_id = random_cluster();
            let seed_store = super::shared_store(cluster_id).await;
            let k_compacted = b"/registry/pods/compact-hydrate-old";
            let k_kept = b"/registry/pods/compact-hydrate-kept";
            let k_interleave = b"/registry/pods/compact-hydrate-interleave";

            let r_old_seed = seed_store
                .cas_txn(put_txn(k_compacted, b"old-v0", 0))
                .await
                .unwrap()
                .revision;
            let r_k1 = seed_store
                .cas_txn(put_txn(k_kept, b"v1", 0))
                .await
                .unwrap()
                .revision;
            let r_k2 = seed_store
                .cas_txn(put_txn(k_kept, b"v2", r_k1))
                .await
                .unwrap()
                .revision;
            let r_int1 = seed_store
                .cas_txn(put_txn(k_interleave, b"int-v1", 0))
                .await
                .unwrap()
                .revision;
            step_down_store(&seed_store).await.unwrap();
            drop(seed_store);

            let cluster = crate::cluster_meta::ClusterDb::open(fdb(), cluster_id)
                .await
                .unwrap();
            let (stop_tx, stop_rx) = watch::channel(false);
            let leadership = crate::election::campaign_until_leader(
                &cluster.db,
                &cluster.layout,
                crate::config::ElectionConfig::default(),
                stop_rx.clone(),
            )
            .await
            .unwrap()
            .unwrap();
            let watch_cfg = WatchConfig {
                prev_kv_cache_bytes: 0,
                publish_batch_ms: 0,
                ..WatchConfig::default()
            };
            let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
            let commit_tracker = Arc::new(crate::commit::CommitTracker::new(
                initial_head,
                watch_cfg.publish_buffer_bytes,
            ));
            let store = Arc::new(Mvcc::open_leader(
                cluster,
                Arc::clone(&leadership.fence),
                crate::config::MvccConfig::default(),
                Arc::clone(&commit_tracker),
                compact,
            ));
            let watcher = Arc::new(Watcher::new(
                Arc::clone(&store),
                commit_tracker,
                initial_head,
                stop_rx,
                watch_cfg,
            ));

            let (s_expired, mut s_expired_rx) = watcher.stream_with_capacity(8).split();
            s_expired
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(k_compacted)),
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_expired_rx.recv().await.unwrap().unwrap();

            let r_mid = store
                .cas_txn(put_txn(k_compacted, b"old-v1", r_old_seed))
                .await
                .unwrap()
                .revision;
            let r_int2 = store
                .cas_txn(put_txn(k_interleave, b"int-v2", r_int1))
                .await
                .unwrap()
                .revision;
            let r3 = store
                .cas_txn(put_txn(k_kept, b"v3", r_k2))
                .await
                .unwrap()
                .revision;

            let (s_live, mut s_live_rx) = watcher.stream_with_capacity(8).split();
            s_live
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(k_kept)),
                        prev_kv: true,
                    },
                    start_revision: r3,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_live_rx.recv().await.unwrap().unwrap();

            let tx_snap = store
                .cluster
                .db
                .tx(crate::metrics::TxOp::WatchHydrate)
                .unwrap();
            let _ = tx_snap.get_read_version().await.unwrap();

            store.compact(r3).await.unwrap();
            assert!(r_mid < r3 && r_int2 < r3);
            for bucket in 0..store.change_buckets() {
                let mut cursor = None;
                while let Some(next) = store
                    .reclaim_step(bucket as i64, cursor.as_deref(), r3)
                    .await
                    .unwrap()
                {
                    cursor = Some(next);
                }
            }
            await_reclaimed(&store, r3).await;

            let snap_before = store
                .read_missing_watch_values_for_test(
                    &tx_snap,
                    &[crate::command::PrevValueRef {
                        key: Bytes::from_static(k_interleave),
                        value_revision: r_int1,
                        required_at_revision: r_int2,
                    }],
                )
                .await
                .unwrap();
            assert_eq!(snap_before.0, 0);
            assert_eq!(snap_before.1[0].as_ref().unwrap().value.as_ref(), b"int-v1");
            drop(tx_snap);

            let snap_resolved = store
                .resolve_watch_values(&[crate::command::PrevValueRef {
                    key: Bytes::from_static(k_interleave),
                    value_revision: r_int1,
                    required_at_revision: r_int2,
                }])
                .await
                .unwrap();
            assert_eq!(snap_resolved, (r3, vec![None]));
            let err_after_compact = store
                .resolve_watch_values(&[crate::command::PrevValueRef {
                    key: Bytes::from_static(k_interleave),
                    value_revision: r_int1,
                    required_at_revision: r3,
                }])
                .await
                .unwrap_err();
            assert!(matches!(err_after_compact, crate::Error::DataLoss(_)));

            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
            let canceled_rev = loop {
                match tokio::time::timeout(Duration::from_secs(5), s_expired_rx.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                {
                    StreamMsg::Canceled {
                        compact_revision, ..
                    } => break compact_revision,
                    StreamMsg::Event { .. } => {
                        panic!("expired watch must not receive compacted event")
                    }
                    StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
                }
            };
            assert_eq!(canceled_rev, r3);

            let live_events = drain_events_until_progress(&s_live, &mut s_live_rx, r3, false).await;
            assert_eq!(live_events.len(), 1);
            assert_eq!(live_events[0].kv.mod_revision, r3);
            assert_eq!(live_events[0].kv.value.as_ref(), b"v3");
            assert_eq!(
                live_events[0].prev_kv.as_ref().unwrap().value.as_ref(),
                b"v2"
            );
            assert!(
                state.hydrate_ops.load(std::sync::atomic::Ordering::Relaxed) > 0,
                "expected watch_hydrate FDB miss read"
            );

            let _ = stop_tx.send(true);
            let _ = publisher.await;
        });
    });
}

#[tokio::test]
async fn test_conflict_barrier_fencing() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig::default()).await;
    let prefix = KeySpan::From(Bytes::from_static(b"/registry/pods/barrier-full/"));
    let key_before = b"/registry/pods/barrier-full/before";
    let key_after = b"/registry/pods/barrier-full/after";
    let key_post = b"/registry/pods/barrier-full/post";

    let (session, mut receiver) = watcher.stream_with_capacity(16).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: prefix,
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { revision: base, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected Created");
    };

    let tx_before = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    let mut mtxn_before = store.new_txn(&tx_before);
    assert!(matches!(
        store
            .prepare_cas(
                &mut mtxn_before,
                &put_txn(key_before, b"committed-first", 0)
            )
            .await
            .unwrap(),
        crate::fdb::WriteStep::Commit(_)
    ));
    drop(mtxn_before);
    tx_before.commit().await.unwrap();

    let tx_after = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    let mut mtxn_after = store.new_txn(&tx_after);
    assert!(matches!(
        store
            .prepare_cas(&mut mtxn_after, &put_txn(key_after, b"stale-after", 0))
            .await
            .unwrap(),
        crate::fdb::WriteStep::Commit(_)
    ));
    drop(mtxn_after);

    let g_unknown = store.commit_tracker().register_inflight(base + 1);
    drop(g_unknown);
    assert_eq!(
        store.commit_tracker().dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let first = loop {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { events, .. } => break events,
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
            StreamMsg::Canceled { .. } => panic!("unexpected cancel"),
        }
    };
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].kv.key.as_ref(), key_before);

    let late_err = tx_after.commit().await.unwrap_err();
    assert!(late_err.is_retryable_not_committed());

    let r_post = store
        .cas_txn(put_txn(key_post, b"after-barrier", 0))
        .await
        .unwrap()
        .revision;
    let tail = drain_events_until_progress(&session, &mut receiver, r_post, false).await;
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].kv.key.as_ref(), key_post);
    assert_eq!(tail[0].kv.mod_revision, r_post);
    assert!(store.commit_tracker().dirty_reason().is_none());
    publisher.abort();
}

#[tokio::test]
async fn test_watch_failover_unpublished_commit() {
    let cluster_id = random_cluster();
    let cluster = crate::cluster_meta::ClusterDb::open(fdb(), cluster_id)
        .await
        .unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let leadership = crate::election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        crate::config::ElectionConfig::default(),
        stop_rx.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let header_ctx = crate::service::HeaderCtx::new(cluster_id, leadership.fence.epoch());
    let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
    let watch = WatchConfig::default();
    let commit_tracker = Arc::new(crate::commit::CommitTracker::new(
        initial_head,
        watch.publish_buffer_bytes,
    ));
    let mvcc = Arc::new(Mvcc::open_leader(
        cluster,
        Arc::clone(&leadership.fence),
        crate::config::MvccConfig::default(),
        Arc::clone(&commit_tracker),
        compact,
    ));
    let watcher = Arc::new(Watcher::new(
        Arc::clone(&mvcc),
        commit_tracker,
        initial_head,
        stop_rx,
        watch,
    ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async {
        let accepted = listener.accept().await.map(|(stream, _)| stream);
        Some((accepted, listener))
    });
    let (srv_stop_tx, srv_stop_rx) = oneshot::channel::<()>();
    let old_server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(WatchServer::new(crate::WatchService::new(
                Arc::clone(&watcher),
                header_ctx,
            )))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = srv_stop_rx.await;
            }),
    );

    let mut old_client = WatchClient::connect(endpoint).await.unwrap();
    let (old_tx, old_rx) = mpsc::channel(8);
    let old_input =
        futures::stream::unfold(old_rx, |mut rx| async { rx.recv().await.map(|m| (m, rx)) });
    let mut old_req = Request::new(old_input);
    old_req
        .metadata_mut()
        .insert("hasleader", "true".parse().unwrap());
    let mut old_out = old_client.watch(old_req).await.unwrap().into_inner();
    old_tx
        .send(create(
            b"/registry/pods/failover/",
            b"/registry/pods/failover0",
            0,
        ))
        .await
        .unwrap();
    let old_created = receive(&mut old_out).await;
    assert!(old_created.created);
    let confirmed_rev = old_created.header.unwrap().revision;

    let r1 = mvcc
        .cas_txn(put_txn(b"/registry/pods/failover/k1", b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = mvcc
        .cas_txn(put_txn(b"/registry/pods/failover/k2", b"v2", 0))
        .await
        .unwrap()
        .revision;
    assert!(watcher.head() < r1);

    let _ = stop_tx.send(true);
    let _ = srv_stop_tx.send(());
    drop(old_tx);
    tokio::time::timeout(Duration::from_secs(5), old_server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), old_out.message())
        .await
        .unwrap()
    {
        Ok(None) => {}
        Err(status) if status.code() == Code::Unavailable => {}
        other => panic!("unexpected old stream outcome on shutdown: {other:?}"),
    }
    step_down_store(&mvcc).await.unwrap();

    let new_backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let server = Server::from_backend(new_backend).await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(
            b"/registry/pods/failover/",
            b"/registry/pods/failover0",
            confirmed_rev + 1,
        ))
        .await
        .unwrap();
    assert!(receive(&mut output).await.created);

    let r3 = server
        .store
        .cas_txn(put_txn(b"/registry/pods/failover/k3", b"v3", 0))
        .await
        .unwrap()
        .revision;
    progress(&sender).await;

    let mut seen = Vec::new();
    loop {
        let msg = receive(&mut output).await;
        let is_empty_progress = msg.events.is_empty()
            && !msg.created
            && !msg.canceled
            && msg.header.as_ref().is_some_and(|h| h.revision >= r3);
        for ev in msg.events {
            let kv = ev.kv.unwrap();
            seen.push((kv.mod_revision, kv.key.to_vec(), kv.value.to_vec()));
        }
        if is_empty_progress {
            break;
        }
    }
    assert_eq!(
        seen,
        vec![
            (r1, b"/registry/pods/failover/k1".to_vec(), b"v1".to_vec()),
            (r2, b"/registry/pods/failover/k2".to_vec(), b"v2".to_vec()),
            (r3, b"/registry/pods/failover/k3".to_vec(), b"v3".to_vec()),
        ]
    );
    server.finish().await;
}
