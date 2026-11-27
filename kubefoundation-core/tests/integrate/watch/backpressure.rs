use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{WatchCancelRequest, WatchRequest};
use tokio::sync::watch;
use tonic::Code;

use super::super::{new_store, put_txn};
use super::*;
use crate::command::{KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::watcher::StreamMsg;

#[tokio::test]
async fn test_watch_lagged_resync() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            page_bytes: 1,
            metrics_interval_ms: 20,
            ..WatchConfig::default()
        },
    )
    .await;
    let runtime = Arc::clone(&watcher);
    let mut publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });
    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    let key = b"/registry/pods/lagged";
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
    let StreamMsg::Created { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected created")
    };

    let mut expected = Vec::new();
    let mut revision = 0;
    for i in 0..20u8 {
        revision = store
            .cas_txn(put_txn(key, &[i; 64], revision))
            .await
            .unwrap()
            .revision;
        expected.push(revision);
        wait_head_or_tailer(&watcher, revision, &mut publisher).await;
    }

    let mut actual = Vec::new();
    while actual.len() < expected.len() {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event {
                watch_id, events, ..
            } => {
                assert_eq!(watch_id, id);
                for event in events {
                    if let Some(&prev_rev) = actual.last() {
                        assert_eq!(event.prev_kv.as_ref().unwrap().mod_revision, prev_rev);
                    } else {
                        assert!(event.prev_kv.is_none());
                    }
                    actual.push(event.kv.mod_revision);
                }
            }
            StreamMsg::Canceled { .. } => panic!("unexpected cancel on lagged watcher"),
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    assert_eq!(actual, expected);

    let live_rev = store
        .cas_txn(put_txn(key, b"after-resync", revision))
        .await
        .unwrap()
        .revision;
    let StreamMsg::Event {
        watch_id, events, ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected live event after resync");
    };
    assert_eq!(watch_id, id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, live_rev);
    assert_eq!(events[0].prev_kv.as_ref().unwrap().mod_revision, revision);
    publisher.abort();
}

#[tokio::test]
async fn test_watch_lagged_compacted() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            page_bytes: 1,
            metrics_interval_ms: 20,
            ..WatchConfig::default()
        },
    )
    .await;
    let runtime = Arc::clone(&watcher);
    let mut publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });
    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    let key = b"/registry/pods/lagged-compacted";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: false,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected created")
    };

    let mut revision = 0;
    let mut revisions = Vec::new();
    for i in 0..16u8 {
        revision = store
            .cas_txn(put_txn(key, &[i; 64], revision))
            .await
            .unwrap()
            .revision;
        revisions.push(revision);
        wait_head_or_tailer(&watcher, revision, &mut publisher).await;
    }
    let compact_rev = revisions[12];
    store.compact(compact_rev).await.unwrap();

    let compacted = loop {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Canceled {
                watch_id: canceled,
                compact_revision,
                ..
            } => {
                assert_eq!(canceled, id);
                break compact_revision;
            }
            StreamMsg::Event { .. } | StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    };
    assert_eq!(compacted, compact_rev);
    publisher.abort();
}

#[tokio::test]
async fn test_watch_minimal_queue_control() {
    let server = Server::start_with_watch(WatchConfig {
        event_queue: 1,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/minimal-queue";
    let compacted = server
        .store
        .cas_txn(put_txn(key, b"v0", 0))
        .await
        .unwrap()
        .revision;
    server.store.compact(compacted).await.unwrap();
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", compacted - 1)).await.unwrap();
    let created = receive(&mut output).await;
    assert!(created.created && !created.canceled);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, created.watch_id);
    assert_eq!(canceled.compact_revision, compacted);

    sender.send(create(key, b"", 0)).await.unwrap();
    let live = receive(&mut output).await;
    assert!(live.created);
    let watch_id = live.watch_id;
    let store = Arc::clone(&server.store);
    let writer = tokio::spawn(async move {
        let mut rev = compacted;
        for i in 1..=20u8 {
            rev = store
                .cas_txn(put_txn(key, &[i], rev))
                .await
                .unwrap()
                .revision;
        }
        rev
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    progress(&sender).await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest { watch_id })),
        })
        .await
        .unwrap();
    let mut saw_cancel = false;
    while !saw_cancel {
        let msg = receive(&mut output).await;
        if msg.canceled && msg.watch_id == watch_id {
            saw_cancel = true;
        }
    }
    let last_rev = writer.await.unwrap();
    server
        .store
        .cas_txn(put_txn(key, b"after-cancel", last_rev))
        .await
        .unwrap();
    progress(&sender).await;
    loop {
        let msg = receive(&mut output).await;
        assert!(msg.watch_id != watch_id || msg.events.is_empty());
        if msg.watch_id == -1 && msg.events.is_empty() && !msg.created && !msg.canceled {
            break;
        }
    }
    server.finish().await;
}

#[test]
fn test_watch_recent_replay_and_lag_resync() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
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
            let (_, store, _, watcher, stop_tx) = bootstrap_unstarted(WatchConfig {
                broadcast_capacity: 2,
                page_bytes: 1,
                recent_max_pages: 3,
                metrics_interval_ms: 20,
                ..WatchConfig::default()
            })
            .await;
            let key = b"/registry/pods/decoupled-recent";

            let (s_no_prev, mut s_no_prev_rx) = watcher.stream_with_capacity(8).split();
            s_no_prev
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: false,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_no_prev_rx.recv().await.unwrap().unwrap();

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

            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
            let initial_no_prev =
                drain_events_until_progress(&s_no_prev, &mut s_no_prev_rx, r3, false).await;
            assert_eq!(
                initial_no_prev
                    .into_iter()
                    .map(|e| e.kv.mod_revision)
                    .collect::<Vec<_>>(),
                vec![r1, r2, r3]
            );

            let (s_recent_hit, mut s_recent_hit_rx) = watcher.stream_with_capacity(8).split();
            s_recent_hit
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: false,
                    },
                    start_revision: r2,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_recent_hit_rx.recv().await.unwrap().unwrap();

            let (s_with_prev_hit, mut s_with_prev_hit_rx) = watcher.stream_with_capacity(8).split();
            s_with_prev_hit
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
            let _ = s_with_prev_hit_rx.recv().await.unwrap().unwrap();

            let r4 = store
                .cas_txn(put_txn(key, b"v4", r3))
                .await
                .unwrap()
                .revision;
            tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(r4))
                .await
                .unwrap();

            let (s_miss, mut s_miss_rx) = watcher.stream_with_capacity(8).split();
            s_miss
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: true,
                    },
                    start_revision: r1,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_miss_rx.recv().await.unwrap().unwrap();

            let hit_events =
                drain_events_until_progress(&s_recent_hit, &mut s_recent_hit_rx, r4, false).await;
            assert_eq!(hit_events.len(), 3);
            assert!(
                state.recent_hits.load(std::sync::atomic::Ordering::Relaxed) >= 2,
                "expected recent buffer hits for both filters"
            );

            let prev_hit_events =
                drain_events_until_progress(&s_with_prev_hit, &mut s_with_prev_hit_rx, r4, false)
                    .await;
            assert_eq!(
                prev_hit_events
                    .iter()
                    .map(|e| (
                        e.kv.mod_revision,
                        e.prev_kv.as_ref().map(|p| p.value.to_vec())
                    ))
                    .collect::<Vec<_>>(),
                vec![
                    (r2, Some(b"v1".to_vec())),
                    (r3, Some(b"v2".to_vec())),
                    (r4, Some(b"v3".to_vec())),
                ]
            );

            let missed = drain_events_until_progress(&s_miss, &mut s_miss_rx, r4, false).await;
            assert_eq!(
                missed
                    .iter()
                    .map(|e| (
                        e.kv.mod_revision,
                        e.prev_kv.as_ref().map(|p| p.value.to_vec())
                    ))
                    .collect::<Vec<_>>(),
                vec![
                    (r1, None),
                    (r2, Some(b"v1".to_vec())),
                    (r3, Some(b"v2".to_vec())),
                    (r4, Some(b"v3".to_vec())),
                ]
            );

            drop((s_no_prev, s_no_prev_rx));
            drop((s_recent_hit, s_recent_hit_rx));
            drop((s_with_prev_hit, s_with_prev_hit_rx));
            drop((s_miss, s_miss_rx));
            state
                .lagged_resyncs
                .store(0, std::sync::atomic::Ordering::Relaxed);

            let (s_lag_prev, mut s_lag_prev_rx) = watcher.stream_with_capacity(1).split();
            s_lag_prev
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
            let _ = s_lag_prev_rx.recv().await.unwrap().unwrap();

            let mut prev_rev = r4;
            let mut tail_revs = Vec::new();
            for i in 5..15usize {
                let val = format!("v{i}");
                prev_rev = store
                    .cas_txn(put_txn(key, val.as_bytes(), prev_rev))
                    .await
                    .unwrap()
                    .revision;
                tail_revs.push((prev_rev, format!("v{}", i - 1).into_bytes()));
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let r_last = prev_rev;
            tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(r_last))
                .await
                .unwrap();

            let lagged =
                drain_events_until_progress(&s_lag_prev, &mut s_lag_prev_rx, r_last, false).await;
            let expected_tail: Vec<(i64, Option<Vec<u8>>)> = tail_revs
                .iter()
                .map(|(rev, prev)| (*rev, Some(prev.clone())))
                .collect();
            assert_eq!(
                lagged
                    .iter()
                    .map(|e| (
                        e.kv.mod_revision,
                        e.prev_kv.as_ref().map(|p| p.value.to_vec())
                    ))
                    .collect::<Vec<_>>(),
                expected_tail
            );
            assert!(
                state
                    .lagged_resyncs
                    .load(std::sync::atomic::Ordering::Relaxed)
                    >= 1,
                "expected s_lag_prev Lagged resync"
            );

            let _ = stop_tx.send(true);
            let _ = publisher.await;
        });
    });
}

#[tokio::test]
async fn test_watch_session_backpressure() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            page_bytes: 1,
            recent_max_pages: 0,
            recent_bytes: 0,
            ..WatchConfig::default()
        },
    )
    .await;
    let base_head = watcher.head();
    let key = b"/registry/pods/session-ownership";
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
    let r4 = store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    let page = store
        .change_page(base_head + 1, r4, None, false, page_limit())
        .await
        .unwrap();
    watcher.publish(page);

    let (drop_ctrl, mut drop_rx) = watcher.stream_with_capacity(1).split();
    assert!(
        drop_ctrl
            .create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Point(Bytes::from_static(key)),
                    prev_kv: false,
                },
                start_revision: r1,
                progress_notify: false,
            })
            .await
            .unwrap()
    );
    let StreamMsg::Created { .. } = drop_rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created");
    };
    assert_eq!(watcher.active_sessions(), 1);
    drop(drop_rx);
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.active_sessions() != 0 || watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!drop_ctrl.cancel(0).await);

    let corrupt_commit = store.cluster.codec.versionstamp(r3);
    let (corrupt_key, _) = store.cluster.layout.change_bucket_range(
        crate::layout::change_bucket(key),
        corrupt_commit,
        corrupt_commit,
    );
    let tx = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    tx.set(&corrupt_key, b"bad");
    tx.commit().await.unwrap();

    let (err_ctrl, mut err_rx) = watcher.stream_with_capacity(1).split();
    assert!(
        err_ctrl
            .create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Point(Bytes::from_static(key)),
                    prev_kv: false,
                },
                start_revision: r1,
                progress_notify: false,
            })
            .await
            .unwrap()
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.active_sessions() != 0 || watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!err_ctrl.cancel(0).await);

    let mut saw_error = false;
    for _ in 0..4 {
        match tokio::time::timeout(Duration::from_secs(2), err_rx.recv())
            .await
            .unwrap()
        {
            Ok(Some(_)) => {}
            Ok(None) => panic!("expected DataLoss error instead of clean close"),
            Err(crate::watcher::SessionError::Core(crate::Error::DataLoss { .. })) => {
                saw_error = true;
                break;
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert!(saw_error);
}

#[test]
fn test_watch_lag_recent_filters() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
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
            let (_, store, _, watcher, stop_tx) = bootstrap_unstarted(WatchConfig {
                broadcast_capacity: 2,
                page_bytes: 1,
                recent_max_pages: 64,
                recent_bytes: 16 * 1024 * 1024,
                publish_batch_ms: 0,
                ..WatchConfig::default()
            })
            .await;
            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));

            let key_a = b"/registry/pods/lag-a/item";
            let key_b = b"/registry/pods/lag-b/item";
            let (ctrl, mut rx) = watcher.stream_with_capacity(1).split();
            ctrl.create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Range {
                        start: Bytes::from_static(b"/registry/pods/lag-a/"),
                        end: Bytes::from_static(b"/registry/pods/lag-a0"),
                    },
                    prev_kv: true,
                },
                start_revision: 0,
                progress_notify: false,
            })
            .await
            .unwrap();
            let StreamMsg::Created { watch_id: id_a, .. } = rx.recv().await.unwrap().unwrap()
            else {
                panic!("expected Created for id_a");
            };
            ctrl.create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Range {
                        start: Bytes::from_static(b"/registry/pods/lag-b/"),
                        end: Bytes::from_static(b"/registry/pods/lag-b0"),
                    },
                    prev_kv: false,
                },
                start_revision: 0,
                progress_notify: false,
            })
            .await
            .unwrap();
            let StreamMsg::Created { watch_id: id_b, .. } = rx.recv().await.unwrap().unwrap()
            else {
                panic!("expected Created for id_b");
            };
            ctrl.create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/lag-f/item")),
                    prev_kv: false,
                },
                start_revision: i64::MAX,
                progress_notify: false,
            })
            .await
            .unwrap();
            let StreamMsg::Created {
                watch_id: id_future,
                ..
            } = rx.recv().await.unwrap().unwrap()
            else {
                panic!("expected Created for id_future");
            };

            let mut rev_a = 0;
            let mut rev_b = 0;
            let mut next_idx = 0usize;
            for round in 0..2usize {
                let mut expected_a: Vec<(i64, Option<Vec<u8>>)> = Vec::new();
                let mut expected_b: Vec<i64> = Vec::new();
                let hits_before = state.recent_hits.load(std::sync::atomic::Ordering::Relaxed);
                for _ in 0..6usize {
                    let prev_a_val =
                        (next_idx > 0).then(|| format!("a{}", next_idx - 1).into_bytes());
                    let val_a = format!("a{next_idx}");
                    rev_a = store
                        .cas_txn(put_txn(key_a, val_a.as_bytes(), rev_a))
                        .await
                        .unwrap()
                        .revision;
                    expected_a.push((rev_a, prev_a_val));
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
                        .await
                        .unwrap();

                    let val_b = format!("b{next_idx}");
                    rev_b = store
                        .cas_txn(put_txn(key_b, val_b.as_bytes(), rev_b))
                        .await
                        .unwrap()
                        .revision;
                    expected_b.push(rev_b);
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_b))
                        .await
                        .unwrap();
                    next_idx += 1;
                }

                let mut got_a: Vec<(i64, Option<Vec<u8>>)> = Vec::new();
                let mut got_b: Vec<i64> = Vec::new();
                let mut prog_a: Option<i64> = None;
                let mut prog_b: Option<i64> = None;

                if round == 0 {
                    for _ in 0..2 {
                        let StreamMsg::Event {
                            watch_id, events, ..
                        } = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                            .await
                            .unwrap()
                            .unwrap()
                            .unwrap()
                        else {
                            panic!("expected pre-lag event");
                        };
                        for ev in events {
                            if watch_id == id_a {
                                assert!(ev.kv.key.starts_with(b"/registry/pods/lag-a/"));
                                got_a.push((
                                    ev.kv.mod_revision,
                                    ev.prev_kv.as_ref().map(|p| p.value.to_vec()),
                                ));
                            } else {
                                assert_eq!(watch_id, id_b);
                                assert!(ev.kv.key.starts_with(b"/registry/pods/lag-b/"));
                                assert!(ev.prev_kv.is_none());
                                got_b.push(ev.kv.mod_revision);
                            }
                        }
                    }
                    tokio::time::timeout(Duration::from_secs(2), async {
                        while state.recent_hits.load(std::sync::atomic::Ordering::Relaxed)
                            <= hits_before
                        {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .unwrap();

                    let prev_a_val = Some(format!("a{}", next_idx - 1).into_bytes());
                    let val_a = format!("a{next_idx}");
                    rev_a = store
                        .cas_txn(put_txn(key_a, val_a.as_bytes(), rev_a))
                        .await
                        .unwrap()
                        .revision;
                    expected_a.push((rev_a, prev_a_val));
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
                        .await
                        .unwrap();

                    let val_b = format!("b{next_idx}");
                    rev_b = store
                        .cas_txn(put_txn(key_b, val_b.as_bytes(), rev_b))
                        .await
                        .unwrap()
                        .revision;
                    expected_b.push(rev_b);
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_b))
                        .await
                        .unwrap();
                    next_idx += 1;
                }

                ctrl.progress().await.unwrap();
                while prog_a.is_none_or(|r| r < rev_b) || prog_b.is_none_or(|r| r < rev_b) {
                    match tokio::time::timeout(Duration::from_secs(5), rx.recv())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap()
                    {
                        StreamMsg::Event {
                            watch_id, events, ..
                        } => {
                            assert_ne!(watch_id, id_future);
                            for ev in events {
                                if watch_id == id_a {
                                    assert!(prog_a.is_none_or(|p| ev.kv.mod_revision > p));
                                    assert!(ev.kv.key.starts_with(b"/registry/pods/lag-a/"));
                                    got_a.push((
                                        ev.kv.mod_revision,
                                        ev.prev_kv.as_ref().map(|p| p.value.to_vec()),
                                    ));
                                } else {
                                    assert_eq!(watch_id, id_b);
                                    assert!(prog_b.is_none_or(|p| ev.kv.mod_revision > p));
                                    assert!(ev.kv.key.starts_with(b"/registry/pods/lag-b/"));
                                    assert!(ev.prev_kv.is_none());
                                    got_b.push(ev.kv.mod_revision);
                                }
                            }
                        }
                        StreamMsg::Progress { watch_id, revision } => {
                            assert_ne!(watch_id, id_future);
                            if watch_id == id_a {
                                prog_a = Some(prog_a.map_or(revision, |p| p.max(revision)));
                                let covered: Vec<_> = expected_a
                                    .iter()
                                    .filter(|(r, _)| *r <= revision)
                                    .cloned()
                                    .collect();
                                assert_eq!(got_a, covered);
                            } else if watch_id == id_b {
                                prog_b = Some(prog_b.map_or(revision, |p| p.max(revision)));
                                let covered: Vec<_> = expected_b
                                    .iter()
                                    .copied()
                                    .filter(|r| *r <= revision)
                                    .collect();
                                assert_eq!(got_b, covered);
                            }
                        }
                        StreamMsg::Canceled { .. } => panic!("unexpected Canceled"),
                        StreamMsg::Created { .. } => {}
                    }
                }
                assert_eq!(got_a, expected_a);
                assert_eq!(got_b, expected_b);
                assert!(state.recent_hits.load(std::sync::atomic::Ordering::Relaxed) > hits_before);
                assert_eq!(watcher.watcher_counts(), (0, 3));
            }

            assert!(state.recent_hits.load(std::sync::atomic::Ordering::Relaxed) >= 2);
            assert_eq!(
                state
                    .lagged_resyncs
                    .load(std::sync::atomic::Ordering::Relaxed),
                0
            );
            drop((ctrl, rx));
            tokio::time::timeout(Duration::from_secs(2), async {
                while watcher.active_sessions() != 0 || watcher.watcher_counts() != (0, 0) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();

            let (abort_ctrl, mut abort_rx) = watcher.stream_with_capacity(1).split();
            abort_ctrl
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key_a)),
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = abort_rx.recv().await.unwrap().unwrap();
            abort_ctrl
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key_b)),
                        prev_kv: false,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = abort_rx.recv().await.unwrap().unwrap();
            assert_eq!(watcher.watcher_counts(), (0, 2));

            let hits_before_abort = state.recent_hits.load(std::sync::atomic::Ordering::Relaxed);
            for i in 0..10usize {
                rev_a = store
                    .cas_txn(put_txn(key_a, format!("abort-a-{i}").as_bytes(), rev_a))
                    .await
                    .unwrap()
                    .revision;
                tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
                    .await
                    .unwrap();
            }
            let _ = abort_rx.recv().await.unwrap().unwrap();
            let _ = abort_rx.recv().await.unwrap().unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while state.recent_hits.load(std::sync::atomic::Ordering::Relaxed)
                    <= hits_before_abort
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(watcher.watcher_counts(), (0, 2));
            drop((abort_ctrl, abort_rx));
            tokio::time::timeout(Duration::from_secs(2), async {
                while watcher.active_sessions() != 0 || watcher.watcher_counts() != (0, 0) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();

            let _ = stop_tx.send(true);
            let _ = publisher.await;
        });
    });
}

#[tokio::test]
async fn test_watch_lag_compacted_cancel() {
    let (_, store, _, watcher, stop_tx) = bootstrap_unstarted(WatchConfig {
        broadcast_capacity: 2,
        page_bytes: 1,
        recent_max_pages: 64,
        recent_bytes: 16 * 1024 * 1024,
        publish_batch_ms: 0,
        ..WatchConfig::default()
    })
    .await;
    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let key_a = b"/registry/pods/lag-cmp-a";
    let key_b = b"/registry/pods/lag-cmp-b";

    let (ctrl, mut rx) = watcher.stream_with_capacity(1).split();
    ctrl.create(WatchCreate {
        filter: WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(key_a)),
            prev_kv: true,
        },
        start_revision: 0,
        progress_notify: false,
    })
    .await
    .unwrap();
    let StreamMsg::Created { watch_id: id_a, .. } = rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created for id_a");
    };
    ctrl.create(WatchCreate {
        filter: WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(key_b)),
            prev_kv: true,
        },
        start_revision: 0,
        progress_notify: false,
    })
    .await
    .unwrap();
    let StreamMsg::Created { watch_id: id_b, .. } = rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created for id_b");
    };

    let mut rev_a = 0;
    let mut rev_b = 0;
    let mut revs = Vec::new();
    for i in 0..10usize {
        rev_a = store
            .cas_txn(put_txn(key_a, format!("a{i}").as_bytes(), rev_a))
            .await
            .unwrap()
            .revision;
        revs.push(rev_a);
        tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
            .await
            .unwrap();
        rev_b = store
            .cas_txn(put_txn(key_b, format!("b{i}").as_bytes(), rev_b))
            .await
            .unwrap()
            .revision;
        revs.push(rev_b);
        tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_b))
            .await
            .unwrap();
    }
    let compact_rev = revs[14];
    store.compact(compact_rev).await.unwrap();

    ctrl.progress().await.unwrap();
    let mut canceled = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Canceled {
                watch_id,
                compact_revision,
                ..
            } => {
                assert_eq!(compact_revision, compact_rev);
                canceled.push(watch_id);
            }
            StreamMsg::Progress { watch_id: -1, .. } => break,
            StreamMsg::Event { .. } | StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    canceled.sort_unstable();
    assert_eq!(canceled, vec![id_a, id_b]);
    assert_eq!(watcher.watcher_counts(), (0, 0));
    drop((ctrl, rx));

    let (abort_ctrl, mut abort_rx) = watcher.stream_with_capacity(1).split();
    abort_ctrl
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key_a)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    abort_ctrl
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key_b)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    let mut revs2 = Vec::new();
    for i in 10..20usize {
        rev_a = store
            .cas_txn(put_txn(key_a, format!("a{i}").as_bytes(), rev_a))
            .await
            .unwrap()
            .revision;
        revs2.push(rev_a);
        tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
            .await
            .unwrap();
    }
    store.compact(revs2[7]).await.unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    drop((abort_ctrl, abort_rx));
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.active_sessions() != 0 || watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let _ = stop_tx.send(true);
    let _ = publisher.await;
}

#[tokio::test]
async fn test_watch_half_close() {
    let server = Server::start_with_watch(WatchConfig {
        event_queue: 1,
        recent_max_pages: 0,
        recent_bytes: 0,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/single-queue";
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
    server.store.compact(r2).await.unwrap();

    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", r1)).await.unwrap();
    drop(sender);
    let created = receive(&mut output).await;
    assert!(created.created && !created.canceled);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, created.watch_id);
    assert_eq!(canceled.compact_revision, r2);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), output.message())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );

    let (probe_tx, mut probe_out) = server.stream().await;
    probe_tx.send(create(key, b"", 0)).await.unwrap();
    let probe_created = receive(&mut probe_out).await;
    assert!(probe_created.created);

    let r3 = server
        .store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;
    let probe_ev = receive(&mut probe_out).await;
    assert_eq!(probe_ev.watch_id, probe_created.watch_id);
    assert_eq!(probe_ev.events[0].kv.as_ref().unwrap().mod_revision, r3);
    drop((probe_tx, probe_out));

    let corrupt_commit = server.store.cluster.codec.versionstamp(r3);
    let (corrupt_key, _) = server.store.cluster.layout.change_bucket_range(
        crate::layout::change_bucket(key),
        corrupt_commit,
        corrupt_commit,
    );
    let tx = server
        .store
        .cluster
        .db
        .tx(crate::metrics::TxOp::TxnCas)
        .unwrap();
    tx.set(&corrupt_key, b"corrupt");
    tx.commit().await.unwrap();

    let (sender2, mut output2) = server.stream().await;
    sender2.send(create(key, b"", r2)).await.unwrap();
    let mut saw_data_loss = false;
    for _ in 0..4 {
        match tokio::time::timeout(Duration::from_secs(5), output2.message())
            .await
            .unwrap()
        {
            Ok(Some(_)) => {}
            Ok(None) => panic!("expected DataLoss status on corrupted sync"),
            Err(status) => {
                assert_eq!(status.code(), Code::DataLoss);
                saw_data_loss = true;
                break;
            }
        }
    }
    assert!(saw_data_loss);
    drop(sender2);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_half_close_active() {
    let server = Server::start_with_watch(WatchConfig {
        recent_max_pages: 0,
        recent_bytes: 0,
        page_bytes: 1,
        ..WatchConfig::default()
    })
    .await;
    let key_live = b"/registry/pods/half-close-live";
    let key_hist = b"/registry/pods/half-close-hist";
    let r_hist1 = server
        .store
        .cas_txn(put_txn(key_hist, b"h1", 0))
        .await
        .unwrap()
        .revision;
    let r_hist2 = server
        .store
        .cas_txn(put_txn(key_hist, b"h2", r_hist1))
        .await
        .unwrap()
        .revision;

    let (sender, mut output) = server.stream().await;
    sender.send(create(key_live, b"", 0)).await.unwrap();
    let created_live = receive(&mut output).await;
    assert!(created_live.created);
    progress(&sender).await;
    let barrier = receive(&mut output).await;
    assert!(!barrier.canceled);
    assert!(barrier.events.is_empty());
    assert!(barrier.header.as_ref().unwrap().revision >= r_hist2);

    sender.send(create(key_hist, b"", r_hist1)).await.unwrap();
    drop(sender);

    let created_hist = receive(&mut output).await;
    assert!(created_hist.created);

    let mut hist_seen = Vec::new();
    while hist_seen.len() < 2 {
        let msg = receive(&mut output).await;
        assert_eq!(msg.watch_id, created_hist.watch_id);
        for ev in msg.events {
            hist_seen.push((
                ev.kv.unwrap().mod_revision,
                ev.prev_kv.map(|prev| prev.value.to_vec()),
            ));
        }
    }
    assert_eq!(
        hist_seen,
        vec![(r_hist1, None), (r_hist2, Some(b"h1".to_vec()))]
    );

    let r_live = server
        .store
        .cas_txn(put_txn(key_live, b"v2", 0))
        .await
        .unwrap()
        .revision;
    let live_ev = receive(&mut output).await;
    assert_eq!(live_ev.watch_id, created_live.watch_id);
    assert_eq!(live_ev.events[0].kv.as_ref().unwrap().mod_revision, r_live);
    server.finish().await;
}
