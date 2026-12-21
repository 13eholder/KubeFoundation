// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn make_batch(revision: i64, events_bytes_hint: usize, prev_bytes: usize) -> CommitBatch {
    let key = bytes::Bytes::from(vec![b'k'; events_bytes_hint]);
    let prev_kv = (prev_bytes > 0).then(|| crate::command::KeyValue {
        key: key.clone(),
        create_revision: 1,
        mod_revision: revision.saturating_sub(1),
        version: 1,
        value: bytes::Bytes::from(vec![b'p'; prev_bytes]),
        lease: 0,
    });
    CommitBatch::for_test(
        revision,
        Instant::now(),
        vec![Event {
            kind: crate::command::EventType::Put,
            kv: crate::command::KeyValue {
                key,
                create_revision: 1,
                mod_revision: revision,
                version: 1,
                value: bytes::Bytes::new(),
                lease: 0,
            },
            prev_kv,
        }],
    )
}

#[tokio::test]
async fn test_commit_tracker_wakes_publisher() {
    for action in ["publish", "release", "unknown", "progress"] {
        let tracker = Arc::new(CommitTracker::new(5, 4096));
        let guard = tracker.register_inflight(6, 1);
        if action == "release" {
            tracker
                .register_inflight(7, 2)
                .complete(make_batch(7, 16, 0));
            assert!(futures::poll!(std::pin::pin!(tracker.notify().notified())).is_ready());
        }
        let mut notified = std::pin::pin!(tracker.notify().notified());
        assert!(futures::poll!(&mut notified).is_pending());

        match action {
            "publish" => guard.complete(make_batch(6, 16, 0)),
            "release" => guard.release(),
            "unknown" => drop(guard),
            "progress" => tracker.request_progress(6),
            _ => unreachable!(),
        }

        assert!(futures::poll!(&mut notified).is_ready(), "{action}");
    }
}

#[test]
fn test_commit_tracker_dirty_priority() {
    let tracker = Arc::new(CommitTracker::new(10, 300));
    let unknown1 = tracker.register_inflight(15, 1 << 3);
    drop(unknown1);
    let unknown2 = tracker.register_inflight(15, 1 << 9);
    drop(unknown2);

    let g1 = tracker.register_inflight(16, 1 << 5);
    g1.complete(make_batch(16, 400, 0));

    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::UnknownCommit,
            from_head: 10,
            barrier_slots,
        } if barrier_slots == ((1 << 3) | (1 << 9))
    ));
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Wait
    ));
}

#[test]
fn test_commit_tracker_failed_attempt() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let failed = tracker.register_inflight(6, 1);
    let ready = tracker.register_inflight(7, 2);
    ready.complete(make_batch(10, 16, 0));

    failed.release();
    match tracker.poll_action(1024, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
            tracker.advance_head(10);
        }
        _ => panic!("expected publication after failed attempt release"),
    }

    tracker.request_progress(10);
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Wait
    ));
}

#[test]
fn test_commit_tracker_buffer_offload() {
    let tracker = Arc::new(CommitTracker::new(0, 500));
    let g1 = tracker.register_inflight(1, 1);
    g1.complete(make_batch(10, 64, 0));
    assert!(tracker.metrics_snapshot().0 > 0);
    let g2 = tracker.register_inflight(1, 2);
    g2.complete(make_batch(20, 256, 0));

    assert_eq!(tracker.metrics_snapshot().0, 0);
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::BufferOffload,
            from_head: 0,
            barrier_slots: 0,
        }
    ));
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Wait
    ));
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_stall_recovery() {
    let clean = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let slow_clean = clean.register_inflight(6, 1);
    let fast_clean = clean.register_inflight(7, 2);
    fast_clean.complete(make_batch(10, 16, 0));
    let deadline = Instant::now() + Duration::from_millis(50);

    tokio::time::advance(Duration::from_millis(49)).await;
    let before = clean.poll_action(1024, Duration::from_millis(50));
    tokio::time::advance(Duration::from_millis(1)).await;
    let at_deadline = clean.poll_action(1024, Duration::from_millis(50));
    clean.finish_recovery(8, 8);
    let after = clean.poll_action(1024, Duration::from_millis(50));
    slow_clean.release();
    let released = clean.poll_action(1024, Duration::from_millis(50));

    assert!(matches!(before, CommitAction::WaitUntil(at) if at == deadline));
    assert!(matches!(
        at_deadline,
        CommitAction::Recover {
            reason: DirtyReason::Stall,
            from_head: 5,
            barrier_slots: 0
        }
    ));
    assert!(
        matches!(after, CommitAction::WaitUntil(at) if at == deadline + Duration::from_millis(50))
    );
    assert!(
        matches!(released, CommitAction::Publish { batches } if batches.len() == 1 && batches[0].revision == 10)
    );
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_unknown_during_recovery() {
    let dirty = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let slow_dirty = dirty.register_inflight(6, 1 << 7);
    let fast_dirty = dirty.register_inflight(7, 1 << 2);
    fast_dirty.complete(make_batch(10, 16, 0));

    tokio::time::advance(Duration::from_millis(60)).await;
    assert!(matches!(
        dirty.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::Stall,
            from_head: 5,
            barrier_slots: 0,
        }
    ));

    drop(slow_dirty);
    dirty.finish_recovery(8, 8);
    assert!(matches!(
        dirty.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::UnknownCommit,
            from_head: 8,
            barrier_slots,
        } if barrier_slots == (1 << 7)
    ));

    dirty.finish_recovery(8, 8);
    match dirty.poll_action(1024, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
        }
        _ => panic!("expected rev 10 to survive mid-recovery dirty cycle"),
    }
}

#[test]
fn test_commit_tracker_spare_capacity() {
    let mut events = Vec::with_capacity(16);
    events.extend(make_batch(1, 32, 0).events);
    let tracker = Arc::new(CommitTracker::new(0, 1024));
    tracker
        .register_inflight(1, 1)
        .complete(CommitBatch::for_test(1, Instant::now(), events));
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::BufferOffload,
            ..
        }
    ));
}

#[test]
fn test_commit_tracker_prev_bytes_budget() {
    let tracker = Arc::new(CommitTracker::new(0, 128 * 1024 * 1024));
    for rev in 1..=5i64 {
        let g = tracker.register_inflight(rev, 1);
        g.complete(make_batch(rev, 32, 1024 * 1024));
    }

    let pending_bytes = tracker.metrics_snapshot().0;

    let result = tracker.poll_action(1024 * 1024, Duration::from_millis(50));

    let CommitAction::Publish { batches } = result else {
        panic!("expected publication")
    };
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].revision, 1);
    assert!(pending_bytes >= 5 * 1024 * 1024);
    assert_eq!(tracker.metrics_snapshot().0, pending_bytes);
}

#[test]
fn test_commit_tracker_previous_value_offload() {
    for (count, len) in [(2, 204), (1, 804)] {
        let tracker = Arc::new(CommitTracker::new(0, 600));

        for rev in 1..=count {
            tracker
                .register_inflight(rev, 1)
                .complete(make_batch(rev, 40, len));
        }
        let action = tracker.poll_action(600, Duration::from_millis(50));

        assert_eq!(tracker.metrics_snapshot().0, 0);
        assert!(
            matches!(
                action,
                CommitAction::Recover {
                    reason: DirtyReason::BufferOffload,
                    from_head: 0,
                    barrier_slots: 0
                }
            ),
            "len {len}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_progress() {
    let tracker = Arc::new(CommitTracker::new(10, 1024 * 1024));
    tracker.request_progress(10);
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Wait
    ));

    tracker.request_progress(15);
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::AdvanceProgress { target: 15 }
    ));
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::AdvanceProgress { target: 15 }
    ));
    tracker.advance_head(15);

    let g_late = tracker.register_inflight(12, 1);
    g_late.complete(make_batch(12, 16, 0));
    assert_eq!(tracker.metrics_snapshot().0, 0);
    assert!(matches!(
        tracker.poll_action(1024, Duration::from_millis(50)),
        CommitAction::Wait
    ));
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_out_of_order_lag() {
    let tracker = Arc::new(CommitTracker::new(5, 4096));
    let first = tracker.register_inflight(6, 1);
    let second = tracker.register_inflight(6, 2);
    second.complete(make_batch(7, 32, 0));
    tokio::time::advance(Duration::from_millis(12)).await;
    first.complete(make_batch(6, 32, 0));
    assert_eq!(tracker.metrics_snapshot().1, Duration::from_millis(12));
    assert!(matches!(
        tracker.poll_action(1, Duration::from_secs(1)),
        CommitAction::Publish { .. }
    ));
    assert_eq!(tracker.metrics_snapshot().1, Duration::from_millis(12));
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_draining_lag() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));

    let g1 = tracker.register_inflight(6, 1);
    g1.complete(make_batch(6, 32, 0));
    tokio::time::advance(Duration::from_millis(12)).await;
    let (bytes, lag) = tracker.metrics_snapshot();
    assert!(bytes > 0);
    assert_eq!(lag, Duration::from_millis(12));

    let published = tracker.poll_action(4096, Duration::from_millis(50));
    tokio::time::advance(Duration::from_millis(33)).await;
    let during = tracker.metrics_snapshot();
    tracker.advance_head(6);

    assert!(
        matches!(published, CommitAction::Publish { batches } if batches.len() == 1 && batches[0].revision == 6)
    );
    assert_eq!(during, (bytes, Duration::from_millis(45)));
    assert_eq!(tracker.metrics_snapshot(), (0, Duration::ZERO));
}

#[test]
fn test_commit_tracker_recovery_prunes_swept_revisions() {
    let tracker = Arc::new(CommitTracker::new(6, 1024 * 1024));
    let g2 = tracker.register_inflight(7, 1);
    g2.complete(make_batch(8, 32, 0));
    let g3 = tracker.register_inflight(9, 2);
    g3.complete(make_batch(10, 32, 0));
    let g_bad = tracker.register_inflight(7, 1 << 4);
    drop(g_bad);

    assert!(matches!(
        tracker.poll_action(4096, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::UnknownCommit,
            from_head: 6,
            barrier_slots,
        } if barrier_slots == (1 << 4)
    ));
    tracker.finish_recovery(8, 8);
    match tracker.poll_action(4096, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
            tracker.advance_head(10);
        }
        _ => panic!("expected rev 10 after recovery pruned rev 8"),
    }
    assert_eq!(tracker.metrics_snapshot(), (0, Duration::ZERO));
}

#[test]
fn test_commit_tracker_advance_head() {
    let tracker = Arc::new(CommitTracker::new(5, 4096));
    for rev in [8, 12] {
        tracker
            .register_inflight(rev, 1)
            .complete(make_batch(rev, 32, 0));
    }

    tracker.advance_head(8);
    let action = tracker.poll_action(4096, Duration::from_millis(50));

    let CommitAction::Publish { batches } = action else {
        panic!("expected publication")
    };
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.revision)
            .collect::<Vec<_>>(),
        [12]
    );
}

#[test]
fn test_commit_tracker_advance_preserves_unknown() {
    let tracker = Arc::new(CommitTracker::new(5, 4096));
    drop(tracker.register_inflight(6, 1 << 11));

    tracker.advance_head(8);
    let action = tracker.poll_action(4096, Duration::from_millis(50));

    assert!(matches!(action, CommitAction::Recover {
        reason: DirtyReason::UnknownCommit, from_head: 8, barrier_slots,
    } if barrier_slots == 1 << 11));
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_late_registration() {
    let tracker = Arc::new(CommitTracker::new(5, 4096));
    let slow = tracker.register_inflight(6, 1);
    tracker
        .register_inflight(6, 2)
        .complete(make_batch(10, 16, 0));
    slow.complete(make_batch(7, 16, 0));
    let next = tracker.register_inflight(6, 4);
    let CommitAction::Publish { batches } = tracker.poll_action(4096, Duration::from_secs(1))
    else {
        panic!("later registration must not block completed commits")
    };
    assert_eq!(
        batches.iter().map(|b| b.revision).collect::<Vec<_>>(),
        [7, 10]
    );
    tracker.advance_head(10);
    tracker.request_progress(11);
    assert!(matches!(
        tracker.poll_action(4096, Duration::from_secs(1)),
        CommitAction::WaitUntil(_)
    ));
    next.release();
    assert!(matches!(
        tracker.poll_action(4096, Duration::from_secs(1)),
        CommitAction::AdvanceProgress { target: 11 }
    ));
}

#[test]
fn test_commit_tracker_page_budget() {
    let tracker = Arc::new(CommitTracker::new(0, 8192));
    let mut events = Vec::with_capacity(16);
    events.extend(make_batch(1, 32, 0).events);
    tracker
        .register_inflight(1, 1)
        .complete(CommitBatch::for_test(1, Instant::now(), events));
    tracker
        .register_inflight(2, 1)
        .complete(make_batch(2, 32, 0));
    let (reserved, _) = tracker.metrics_snapshot();
    assert!(reserved > 1024);
    let CommitAction::Publish { batches } = tracker.poll_action(1024, Duration::from_secs(1))
    else {
        panic!("expected both commits to fit on one page")
    };
    assert_eq!(batches.len(), 2);
    assert_eq!(tracker.metrics_snapshot().0, reserved);
    tracker.advance_head(2);
    assert_eq!(tracker.metrics_snapshot().0, 0);
}
