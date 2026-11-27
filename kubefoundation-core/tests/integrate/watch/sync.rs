use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{WatchCancelRequest, WatchRequest};
use tokio::sync::{mpsc, watch};
use tonic::Code;

use super::super::{fdb, leased_put, new_store, pods_query, put_txn, random_cluster};
use super::*;
use crate::command::{ChangePageLimit, KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::mvcc::{ExpiredLease, RevokeStep};
use crate::watcher::{StreamMsg, SyncMsg, sync_task};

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
    assert!(watcher.needs_prev_kv());

    let no_prev_page = store
        .change_page(base_head + 1, r2, None, false, page_limit())
        .await
        .unwrap();
    assert!(!no_prev_page.has_prev_kv);
    watcher.publish(no_prev_page);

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
        panic!("expected downgraded prev_kv event")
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

    control.progress().await.unwrap();
    let progress_target = store.current_revision().await.unwrap();
    let empty_page = store
        .change_page(prev_rev + 1, progress_target, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(empty_page);
    let StreamMsg::Progress {
        watch_id: id,
        revision,
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected per-watch progress excluding future watch")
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
    assert!(watcher.needs_prev_kv());
    assert_eq!(watcher.watcher_counts(), (0, 1));

    drop(control);
    drop(receiver);

    tokio::time::timeout(Duration::from_secs(5), async {
        while watcher.needs_prev_kv() || watcher.watcher_counts() != (0, 0) {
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
    let watcher = new_watcher(&store, stopped, WatchConfig::default()).await;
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

    let (sync_tx, mut sync_rx) = mpsc::channel(8);
    let sync_handle = tokio::spawn(sync_task(
        Arc::clone(&watcher),
        7,
        WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(key)),
            prev_kv: true,
        },
        r1,
        sync_tx,
    ));

    let SyncMsg::TryHandoff {
        watch_id,
        next_rev: next,
        reply,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), sync_rx.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected initial TryHandoff while watcher.head() < r1")
    };
    assert_eq!((watch_id, next), (7, r1));
    assert!(watcher.head() < r1);
    reply.send(Some(r3)).unwrap();

    let mut synced_revs = Vec::new();
    let final_reply = loop {
        match tokio::time::timeout(Duration::from_secs(5), sync_rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            SyncMsg::Page {
                watch_id, events, ..
            } => {
                assert_eq!(watch_id, 7);
                for event in events {
                    if let Some(&prev) = synced_revs.last() {
                        assert_eq!(event.prev_kv.as_ref().unwrap().mod_revision, prev);
                    } else {
                        assert!(event.prev_kv.is_none());
                    }
                    synced_revs.push(event.kv.mod_revision);
                }
            }
            SyncMsg::TryHandoff {
                watch_id,
                next_rev: next,
                reply,
                ..
            } => {
                assert_eq!((watch_id, next), (7, r3 + 1));
                break reply;
            }
            SyncMsg::Compacted { .. } => panic!("unexpected compacted"),
        }
    };
    assert_eq!(synced_revs, vec![r1, r2, r3]);
    final_reply.send(None).unwrap();
    tokio::time::timeout(Duration::from_secs(5), sync_handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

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
            seen.push(event.kv.mod_revision);
        }
    }
    assert_eq!(seen, vec![r1, r2, r3]);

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
    let StreamMsg::Event { events, .. } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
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
