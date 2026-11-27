use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{WatchCancelRequest, WatchRequest};
use tokio::sync::watch;
use tonic::Code;

use super::super::{fdb, leased_put, new_store, pods_query, put_txn, random_cluster};
use super::*;
use crate::command::{ChangePageLimit, KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::mvcc::{ExpiredLease, RevokeStep};
use crate::watcher::StreamMsg;

#[tokio::test]
async fn test_watch_list_handoff_progress() {
    let server = Server::start().await;
    let key = b"/registry/pods/handoff";
    let first = server
        .store
        .cas_txn(put_txn(key, b"initial", 0))
        .await
        .unwrap()
        .revision;
    let listed = server.store.range(pods_query(false, 0)).await.unwrap();
    let mut expected = Vec::new();
    let mut latest = first;
    for i in 0..24u8 {
        latest = server
            .store
            .cas_txn(put_txn(key, &[i], latest))
            .await
            .unwrap()
            .revision;
        expected.push(latest);
    }
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(
            b"/registry/pods/",
            b"/registry/pods0",
            listed.revision + 1,
        ))
        .await
        .unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);
    let store = Arc::clone(&server.store);
    let writer = tokio::spawn(async move {
        let mut revisions = Vec::new();
        for i in 24..48u8 {
            latest = store
                .cas_txn(put_txn(key, &[i], latest))
                .await
                .unwrap()
                .revision;
            revisions.push(latest);
        }
        revisions
    });
    let mut actual = Vec::new();
    while actual.len() < 48 {
        let response = receive(&mut output).await;
        assert!(!response.canceled);
        for event in response.events {
            let kv = event.kv.unwrap();
            assert_eq!(
                event.prev_kv.unwrap().mod_revision,
                actual.last().copied().unwrap_or(first)
            );
            actual.push(kv.mod_revision);
        }
    }
    expected.extend(writer.await.unwrap());
    assert_eq!(actual, expected);
    let unrelated = server
        .store
        .cas_txn(put_txn(b"/unrelated", b"outside", 0))
        .await
        .unwrap()
        .revision;
    progress(&sender).await;
    let barrier = receive(&mut output).await;
    assert_eq!(barrier.watch_id, -1);
    assert!(barrier.events.is_empty());
    assert!(barrier.header.unwrap().revision >= unrelated);
    let resume = expected.last().copied().unwrap() + 1;
    drop(output);
    drop(sender);
    let new = server
        .store
        .cas_txn(put_txn(key, b"resume", *expected.last().unwrap()))
        .await
        .unwrap()
        .revision;
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", resume)).await.unwrap();
    assert!(receive(&mut output).await.created);
    let event = receive(&mut output).await.events.remove(0);
    assert_eq!(event.kv.unwrap().mod_revision, new);
    assert_eq!(
        event.prev_kv.unwrap().mod_revision,
        *expected.last().unwrap()
    );
    server.finish().await;
    let error = tokio::time::timeout(Duration::from_secs(5), output.message())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
}

#[tokio::test]
async fn test_watch_compact_boundary() {
    let server = Server::start().await;
    let key = b"/registry/pods/compact-watch";
    let revision = server
        .store
        .cas_txn(put_txn(key, b"kept", 0))
        .await
        .unwrap()
        .revision;
    server.store.compact(revision).await.unwrap();
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", revision - 1)).await.unwrap();
    assert!(receive(&mut output).await.created);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.compact_revision, revision);
    sender.send(create(key, b"", revision)).await.unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);
    let event = receive(&mut output).await;
    assert_eq!(event.watch_id, created.watch_id);
    assert_eq!(event.events[0].kv.as_ref().unwrap().mod_revision, revision);
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: created.watch_id,
            })),
        })
        .await
        .unwrap();
    assert!(receive(&mut output).await.canceled);
    sender.send(create(key, b"", revision + 1)).await.unwrap();
    assert!(receive(&mut output).await.created);
    progress(&sender).await;
    let barrier = receive(&mut output).await;
    assert!(barrier.events.is_empty());
    assert_eq!(barrier.watch_id, -1);
    assert!(barrier.header.unwrap().revision > revision);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_edge_transitions() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            ..WatchConfig::default()
        },
    )
    .await;
    let base_head = watcher.head();
    let key = b"/registry/pods/edge-prev";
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

    let (control, mut receiver) = watcher.stream_with_capacity(1).split();
    control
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
        watch_id: prev_id, ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected created")
    };

    let page = store
        .change_page(base_head + 1, r2, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(page);

    let StreamMsg::Event {
        watch_id: id,
        events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected prev_kv event")
    };
    assert_eq!(id, prev_id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, r2);
    assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");

    control
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/edge-future")),
                prev_kv: true,
            },
            start_revision: i64::MAX,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: future_id,
        ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected future created")
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        while watcher.watcher_counts() != (0, 2) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let mut prev_rev = r2;
    let mut lagged_revs = Vec::new();
    for i in 0..10u8 {
        let rev = store
            .cas_txn(put_txn(key, &[i], prev_rev))
            .await
            .unwrap()
            .revision;
        let page = store
            .change_page(prev_rev + 1, rev, None, true, page_limit())
            .await
            .unwrap();
        watcher.publish(page);
        lagged_revs.push(rev);
        prev_rev = rev;
    }

    let mut got = Vec::new();
    while got.len() < lagged_revs.len() {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event {
                watch_id: id,
                events,
                ..
            } => {
                assert_eq!(id, prev_id);
                for event in events {
                    got.push(event.kv.mod_revision);
                }
            }
            StreamMsg::Canceled { .. } => panic!("future or lagged watch unexpectedly canceled"),
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    assert_eq!(got, lagged_revs);

    let mut prog_rx = watcher.subscribe_progress_target();
    let mut published_up_to = prev_rev;
    control.progress().await.unwrap();
    let StreamMsg::Progress {
        watch_id: id,
        revision,
    } = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                res = prog_rx.changed() => {
                    res.unwrap();
                    let target = *prog_rx.borrow_and_update();
                    if target > published_up_to {
                        let empty_page = store
                            .change_page(published_up_to + 1, target, None, true, page_limit())
                            .await
                            .unwrap();
                        watcher.publish(empty_page);
                        published_up_to = target;
                    }
                }
                msg = receiver.recv() => {
                    match msg.unwrap().unwrap() {
                        StreamMsg::Progress { watch_id, revision } => {
                            return StreamMsg::Progress { watch_id, revision };
                        }
                        _ => panic!("expected per-watch progress excluding future watch"),
                    }
                }
            }
        }
    })
    .await
    .unwrap()
    else {
        unreachable!()
    };
    assert_eq!(id, prev_id);
    assert!(revision >= prev_rev);

    assert!(control.cancel(prev_id).await);
    let StreamMsg::Canceled { watch_id: id, .. } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected prev_id cancel")
    };
    assert_eq!(id, prev_id);
    assert_ne!(future_id, prev_id);
    assert_eq!(watcher.watcher_counts(), (0, 1));

    drop(control);
    drop(receiver);

    tokio::time::timeout(Duration::from_secs(5), async {
        while watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_watch_handoff_behind_local_head() {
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
    let key = b"/registry/pods/handoff-behind";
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

    let p1 = store
        .change_page(base_head + 1, r1, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p1);

    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    session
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
    let StreamMsg::Created { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected created")
    };

    let p23 = store
        .change_page(r1 + 1, r3, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p23);

    let mut seen = Vec::new();
    while seen.len() < 3 {
        let StreamMsg::Event {
            watch_id, events, ..
        } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            continue;
        };
        assert_eq!(watch_id, id);
        for event in events {
            seen.push((
                event.kv.mod_revision,
                event.prev_kv.map(|prev| prev.mod_revision),
            ));
        }
    }
    assert_eq!(seen, vec![(r1, None), (r2, Some(r1)), (r3, Some(r2))]);
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.watcher_counts() != (0, 1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let (ahead_session, mut ahead_receiver) = watcher.stream_with_capacity(1).split();
    ahead_session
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
    let StreamMsg::Created {
        watch_id: ahead_id, ..
    } = ahead_receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected created for ahead handoff")
    };
    let mut ahead_seen = Vec::new();
    while ahead_seen.len() < 3 {
        let StreamMsg::Event {
            watch_id, events, ..
        } = tokio::time::timeout(Duration::from_secs(5), ahead_receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            continue;
        };
        assert_eq!(watch_id, ahead_id);
        for event in events {
            ahead_seen.push((
                event.kv.mod_revision,
                event.prev_kv.map(|prev| prev.mod_revision),
            ));
        }
    }
    assert_eq!(ahead_seen, vec![(r1, None), (r2, Some(r1)), (r3, Some(r2))]);
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.watcher_counts() != (0, 2) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let r4 = store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    let p4 = store
        .change_page(r3 + 1, r4, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p4);
    for rx in [&mut receiver, &mut ahead_receiver] {
        let StreamMsg::Event { events, .. } =
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        else {
            panic!("expected live r4 event")
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kv.mod_revision, r4);
        assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v3");
    }
}

#[tokio::test]
async fn test_watch_sync_pool_bounded() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            page_bytes: 1,
            sync_bucket_page: 1,
            recent_max_pages: 0,
            recent_bytes: 0,
            ..WatchConfig::default()
        },
    )
    .await;

    let mut init_revs = Vec::new();
    let mut upd_revs = Vec::new();
    for i in 0..10usize {
        let key = format!("/registry/pods/pool-{i:02}/item");
        let r1 = store
            .cas_txn(put_txn(key.as_bytes(), b"v1", 0))
            .await
            .unwrap()
            .revision;
        init_revs.push(r1);
    }
    let noise_key = keys_in_bucket("/registry/configmaps/pool-noise-", 0, 1)
        .pop()
        .unwrap();
    let mut noise_rev = 0;
    for _ in 0..20usize {
        noise_rev = store
            .cas_txn(put_txn(&noise_key, b"n", noise_rev))
            .await
            .unwrap()
            .revision;
    }
    for (i, &rev) in init_revs.iter().enumerate() {
        let key = format!("/registry/pods/pool-{i:02}/item");
        let val = format!("v2-{i}");
        let r2 = store
            .cas_txn(put_txn(key.as_bytes(), val.as_bytes(), rev))
            .await
            .unwrap()
            .revision;
        upd_revs.push(r2);
    }

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(upd_revs[9]))
        .await
        .unwrap();

    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    type WatchLog = Vec<(Vec<u8>, i64, Option<Vec<u8>>)>;
    let mut per_watch: std::collections::HashMap<i64, WatchLog> = std::collections::HashMap::new();
    let mut watch_ids = Vec::with_capacity(10);
    let init_start = init_revs[0];
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<(i64, i64)>();
    let mut cancel_tx = Some(cancel_tx);
    let feeder = tokio::spawn(async move {
        for i in 0..10usize {
            let start = format!("/registry/pods/pool-{i:02}/");
            let end = format!("/registry/pods/pool-{i:02}0");
            session
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Range {
                            start: Bytes::from(start),
                            end: Bytes::from(end),
                        },
                        prev_kv: true,
                    },
                    start_revision: init_start,
                    progress_notify: false,
                })
                .await
                .unwrap();
        }
        let (cancel_a, cancel_b) = cancel_rx.await.unwrap();
        assert!(session.cancel(cancel_a).await);
        assert!(session.cancel(cancel_b).await);
        session
    });

    let mut canceled = std::collections::HashSet::new();
    while cancel_tx.is_some()
        || canceled.len() < 2
        || (0..10usize)
            .filter(|i| *i != 2 && *i != 9)
            .any(|i| per_watch.get(&watch_ids[i]).map_or(0, Vec::len) < 2)
    {
        match tokio::time::timeout(Duration::from_secs(10), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Created { watch_id, .. } => {
                watch_ids.push(watch_id);
                if watch_ids.len() == 10
                    && let Some(tx) = cancel_tx.take()
                {
                    let _ = tx.send((watch_ids[2], watch_ids[9]));
                }
            }
            StreamMsg::Event {
                watch_id, events, ..
            } => {
                assert!(!canceled.contains(&watch_id));
                let entry = per_watch.entry(watch_id).or_default();
                for ev in events {
                    entry.push((
                        ev.kv.key.to_vec(),
                        ev.kv.mod_revision,
                        ev.prev_kv.map(|p| p.value.to_vec()),
                    ));
                }
            }
            StreamMsg::Canceled { watch_id, .. } => {
                canceled.insert(watch_id);
            }
            StreamMsg::Progress { .. } => {}
        }
    }
    let session = feeder.await.unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        while watcher.watcher_counts() != (0, 8) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let mut live_revs = Vec::with_capacity(10);
    for (i, &rev) in upd_revs.iter().enumerate() {
        let key = format!("/registry/pods/pool-{i:02}/item");
        let val = format!("v3-{i}");
        let r3 = store
            .cas_txn(put_txn(key.as_bytes(), val.as_bytes(), rev))
            .await
            .unwrap()
            .revision;
        live_revs.push(r3);
        tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(r3))
            .await
            .unwrap();
    }

    let tail =
        drain_watch_events_until_progress(&session, &mut receiver, live_revs[9], false).await;
    publisher.abort();

    for i in 0..10usize {
        let id = watch_ids[i];
        let key = format!("/registry/pods/pool-{i:02}/item").into_bytes();
        if i == 2 || i == 9 {
            assert!(
                tail.iter()
                    .all(|(wid, ev)| *wid != id && ev.kv.key.as_ref() != key.as_slice())
            );
            continue;
        }
        let seq = per_watch.get(&id).unwrap();
        assert_eq!(
            seq,
            &vec![
                (key.clone(), init_revs[i], None),
                (key.clone(), upd_revs[i], Some(b"v1".to_vec())),
            ]
        );
        let expected_prev = format!("v2-{i}").into_bytes();
        let (_, live_ev) = tail
            .iter()
            .find(|(wid, ev)| *wid == id && ev.kv.key.as_ref() == key.as_slice())
            .expect("missing post-lag live event");
        assert_eq!(live_ev.kv.mod_revision, live_revs[i]);
        assert_eq!(
            live_ev.prev_kv.as_ref().unwrap().value.as_ref(),
            expected_prev.as_slice()
        );
    }
    assert_eq!(tail.len(), 8);
}

#[tokio::test]
async fn test_watch_sync_pool_cancel_queued() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            page_bytes: 1,
            sync_bucket_page: 1,
            recent_max_pages: 0,
            recent_bytes: 0,
            ..WatchConfig::default()
        },
    )
    .await;
    let head_init = watcher.head();

    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<(i64, i64)>();
    let feeder = tokio::spawn(async move {
        for i in 0..10usize {
            let start = format!("/registry/pods/poolq-{i:02}/");
            let end = format!("/registry/pods/poolq-{i:02}0");
            session
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Range {
                            start: Bytes::from(start),
                            end: Bytes::from(end),
                        },
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
        }
        let (cancel_a, cancel_b) = cancel_rx.await.unwrap();
        assert!(session.cancel(cancel_a).await);
        assert!(session.cancel(cancel_b).await);
        session
    });

    let mut watch_ids = Vec::with_capacity(10);
    while watch_ids.len() < 10 {
        let StreamMsg::Created { watch_id, .. } =
            tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        else {
            panic!("expected Created for poolq watch");
        };
        watch_ids.push(watch_id);
    }
    assert_eq!(watcher.watcher_counts(), (0, 10));

    let noise_key = keys_in_bucket("/registry/configmaps/poolq-noise-", 0, 1)
        .pop()
        .unwrap();
    let mut noise_rev = 0;
    let mut noise_revs = Vec::with_capacity(35);
    for _ in 0..35usize {
        noise_rev = store
            .cas_txn(put_txn(&noise_key, b"n", noise_rev))
            .await
            .unwrap()
            .revision;
        noise_revs.push(noise_rev);
    }
    let mut item_revs = Vec::with_capacity(10);
    for i in 0..10usize {
        let key = format!("/registry/pods/poolq-{i:02}/item");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), b"v1", 0))
            .await
            .unwrap()
            .revision;
        item_revs.push(rev);
    }

    let p1 = store
        .change_page(head_init + 1, noise_revs[11], None, true, page_limit())
        .await
        .unwrap();
    let p2 = store
        .change_page(noise_revs[11] + 1, noise_revs[23], None, true, page_limit())
        .await
        .unwrap();
    let p3 = store
        .change_page(noise_revs[23] + 1, noise_revs[34], None, true, page_limit())
        .await
        .unwrap();
    let p4 = store
        .change_page(noise_revs[34] + 1, item_revs[9], None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p1);
    watcher.publish(p2);
    watcher.publish(p3);
    watcher.publish(p4);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (syncing, _) = watcher.watcher_counts();
            if syncing >= 9 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    cancel_tx.send((watch_ids[2], watch_ids[9])).unwrap();

    type WatchLog = Vec<(Vec<u8>, i64, Option<Vec<u8>>)>;
    let mut per_watch: std::collections::HashMap<i64, WatchLog> = std::collections::HashMap::new();
    let mut canceled = std::collections::HashSet::new();
    while canceled.len() < 2
        || (0..10usize)
            .filter(|i| *i != 2 && *i != 9)
            .any(|i| per_watch.get(&watch_ids[i]).map_or(0, Vec::len) < 1)
    {
        match tokio::time::timeout(Duration::from_secs(10), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event {
                watch_id, events, ..
            } => {
                assert!(!canceled.contains(&watch_id));
                let entry = per_watch.entry(watch_id).or_default();
                for ev in events {
                    entry.push((
                        ev.kv.key.to_vec(),
                        ev.kv.mod_revision,
                        ev.prev_kv.map(|p| p.value.to_vec()),
                    ));
                }
            }
            StreamMsg::Canceled { watch_id, .. } => {
                canceled.insert(watch_id);
            }
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    let session = feeder.await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while watcher.watcher_counts() != (0, 8) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    store
        .cas_txn(put_txn(
            b"/registry/pods/poolq-02/item",
            b"dead2",
            item_revs[2],
        ))
        .await
        .unwrap();
    store
        .cas_txn(put_txn(
            b"/registry/pods/poolq-09/item",
            b"dead9",
            item_revs[9],
        ))
        .await
        .unwrap();
    let r_tail = store
        .cas_txn(put_txn(
            b"/registry/pods/poolq-00/item",
            b"v2",
            item_revs[0],
        ))
        .await
        .unwrap()
        .revision;
    let p_tail = store
        .change_page(item_revs[9] + 1, r_tail, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p_tail);

    let mut prog_rx = watcher.subscribe_progress_target();
    let mut published_up_to = r_tail;
    session.progress().await.unwrap();
    let mut tail_seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                res = prog_rx.changed() => {
                    res.unwrap();
                    let target = *prog_rx.borrow_and_update();
                    if target > published_up_to {
                        let empty_page = store
                            .change_page(published_up_to + 1, target, None, true, page_limit())
                            .await
                            .unwrap();
                        watcher.publish(empty_page);
                        published_up_to = target;
                    }
                }
                msg = receiver.recv() => {
                    match msg.unwrap().unwrap() {
                        StreamMsg::Event { watch_id, events, .. } => {
                            for ev in events {
                                tail_seen.push((watch_id, ev));
                            }
                        }
                        StreamMsg::Progress { revision, .. } if revision >= r_tail => break,
                        StreamMsg::Progress { .. } | StreamMsg::Created { .. } => {}
                        StreamMsg::Canceled { .. } => panic!("unexpected Canceled in post-cancel tail"),
                    }
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(tail_seen.len(), 1);
    assert_eq!(tail_seen[0].0, watch_ids[0]);
    assert_eq!(tail_seen[0].1.kv.mod_revision, r_tail);
    assert_eq!(
        tail_seen[0].1.prev_kv.as_ref().unwrap().value.as_ref(),
        b"v1"
    );

    for (i, &id) in watch_ids.iter().enumerate() {
        if i == 2 || i == 9 {
            assert!(canceled.contains(&id));
            continue;
        }
        let key = format!("/registry/pods/poolq-{i:02}/item").into_bytes();
        assert_eq!(
            per_watch.get(&id).unwrap(),
            &vec![(key, item_revs[i], None)]
        );
    }
}

#[tokio::test]
async fn test_watch_lease_revoke_batch() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    assert!(receive(&mut output).await.created);

    let lease = server.lessor.grant(5).await.unwrap().0;
    let total = 30usize;
    let mut put_values = std::collections::HashMap::new();
    for i in 0..total {
        let key = format!("/registry/pods/batch-watch-{i:02}");
        let val = format!("val-{i:02}");
        server
            .store
            .cas_txn(leased_put(key.as_bytes(), val.as_bytes(), 0, lease))
            .await
            .unwrap();
        put_values.insert(key.into_bytes(), val.into_bytes());
    }

    let mut puts_seen = 0usize;
    while puts_seen < total {
        let msg = receive(&mut output).await;
        for event in msg.events {
            if event.r#type == kubefoundation_proto::mvccpb::event::EventType::Put as i32 {
                puts_seen += 1;
            }
        }
    }

    let mut delete_revs = Vec::new();
    let mut deleted_keys = std::collections::HashMap::new();
    while deleted_keys.len() < total {
        let msg = receive(&mut output).await;
        for event in msg.events {
            assert_eq!(
                event.r#type,
                kubefoundation_proto::mvccpb::event::EventType::Delete as i32
            );
            let kv = event.kv.unwrap();
            let prev = event.prev_kv.unwrap();
            assert_eq!(prev.key, kv.key);
            assert_eq!(prev.value.as_ref(), put_values[kv.key.as_ref()].as_slice());
            delete_revs.push(kv.mod_revision);
            deleted_keys.insert(kv.key.to_vec(), ());
        }
    }
    assert_eq!(deleted_keys.len(), total);
    assert!(delete_revs.windows(2).all(|w| w[0] == w[1]));
    server.finish().await;
}

#[tokio::test]
async fn test_revoke_page_sync_scan() {
    let cluster = random_cluster();
    let watch = WatchConfig {
        page_bytes: 8192,
        sync_bucket_page: 4,
        ..WatchConfig::default()
    };
    let backend = bootstrap_backend_with_watch(fdb(), cluster, watch)
        .await
        .unwrap();
    let server = Server::from_backend(backend).await;

    let lease = server.lessor.grant(30).await.unwrap().0;
    let expiry_ms = super::lease_record(&server.store, lease)
        .await
        .unwrap()
        .expire_at_ms;
    let payload = vec![b'z'; 4096];
    for i in 0..5usize {
        let key = format!("/registry/pods/revoke-budget-{i}");
        server
            .store
            .cas_txn(leased_put(key.as_bytes(), &payload, 0, lease))
            .await
            .unwrap();
    }
    let mut handle = ExpiredLease::for_test(lease, expiry_ms);
    assert_eq!(
        server
            .store
            .revoke_lease_step(&mut handle, 1000, watch.page_bytes)
            .await
            .unwrap(),
        crate::mvcc::RevokeStep::Continue
    );
    assert_eq!(
        server
            .store
            .revoke_lease_step(&mut handle, 1000, watch.page_bytes)
            .await
            .unwrap(),
        crate::mvcc::RevokeStep::Continue
    );
    while server
        .store
        .revoke_lease_step(&mut handle, 1000, watch.page_bytes)
        .await
        .unwrap()
        == RevokeStep::Continue
    {}
    let remaining = server.store.range(pods_query(true, 0)).await.unwrap();
    assert_eq!(remaining.count, 0);

    let target_key = b"/registry/pods/sync-target";
    let start_rev = server.store.current_revision().await.unwrap() + 1;
    for i in 0..24usize {
        let noise = format!("/registry/configmaps/noise-{i:02}");
        server
            .store
            .cas_txn(put_txn(noise.as_bytes(), b"n", 0))
            .await
            .unwrap();
    }
    let hit_rev = server
        .store
        .cas_txn(put_txn(target_key, b"hit", 0))
        .await
        .unwrap()
        .revision;

    let page = server
        .store
        .sync_change_page(
            start_rev,
            hit_rev,
            &KeySpan::Point(Bytes::from_static(target_key)),
            false,
            ChangePageLimit {
                page_bytes: 1024 * 1024,
                bucket_page: 4,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].kv.mod_revision, hit_rev);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_sync_bucket_frontier() {
    let store = new_store().await;
    let bucket_keys = super::keys_in_bucket("/registry/pods/dedup", 0, 129);
    let target = bucket_keys[127].as_slice();
    let start_rev = store.current_revision().await.unwrap() + 1;
    let mut target_rev = 0;
    let mut end_rev = 0;
    for (idx, key) in bucket_keys.iter().enumerate() {
        let rev = store.cas_txn(put_txn(key, b"v", 0)).await.unwrap().revision;
        if idx == 127 {
            target_rev = rev;
        }
        end_rev = rev;
    }

    let page = store
        .sync_change_page(
            start_rev,
            end_rev,
            &KeySpan::Point(Bytes::copy_from_slice(target)),
            false,
            ChangePageLimit {
                page_bytes: 1024 * 1024,
                bucket_page: 128,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].kv.mod_revision, target_rev);
}
