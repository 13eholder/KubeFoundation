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

#[test]
fn test_commit_tracker_dirty_priority() {
    let tracker = Arc::new(CommitTracker::new(10, 300));
    let unknown = tracker.register_inflight(15);
    drop(unknown);

    let g1 = tracker.register_inflight(16);
    g1.complete(16, make_batch(16, 400, 0));

    assert!(matches!(
        tracker.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::UnknownCommit,
            from_head: 10,
        }
    ));
    assert!(matches!(
        tracker.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Wait
    ));
}

#[test]
fn test_commit_tracker_failed_attempt() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let failed = tracker.register_inflight(6);
    let ready = tracker.register_inflight(7);
    ready.complete(10, make_batch(10, 16, 0));

    failed.release();
    match tracker.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
            tracker.finish_drain(10);
        }
        _ => panic!("expected publication after failed attempt release"),
    }

    assert!(matches!(
        tracker.poll_action(1024, 10, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Wait
    ));
}

#[test]
fn test_commit_tracker_buffer_offload() {
    let tracker = Arc::new(CommitTracker::new(0, 300));
    let g1 = tracker.register_inflight(1);
    g1.complete(10, make_batch(10, 64, 0));
    let g2 = tracker.register_inflight(1);
    g2.complete(20, make_batch(20, 256, 0));

    assert_eq!(tracker.metrics_snapshot().0, 0);
    assert!(matches!(
        tracker.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::BufferOffload,
            from_head: 0,
        }
    ));
    assert!(matches!(
        tracker.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Wait
    ));
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_stall_recovery() {
    let clean = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let slow_clean = clean.register_inflight(6);
    let fast_clean = clean.register_inflight(7);
    fast_clean.complete(10, make_batch(10, 16, 0));

    assert!(matches!(
        clean.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::WaitUntil(_)
    ));

    tokio::time::advance(Duration::from_millis(60)).await;
    assert!(matches!(
        clean.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::Stall,
            from_head: 5,
        }
    ));

    clean.finish_recovery(8, 8);
    assert!(matches!(
        clean.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::WaitUntil(_)
    ));
    slow_clean.release();
    match clean.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
            clean.finish_drain(10);
        }
        _ => panic!("expected buffered rev 10 after slow guard release"),
    }

    let dirty = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let slow_dirty = dirty.register_inflight(6);
    let fast_dirty = dirty.register_inflight(7);
    fast_dirty.complete(10, make_batch(10, 16, 0));

    tokio::time::advance(Duration::from_millis(60)).await;
    assert!(matches!(
        dirty.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::Stall,
            from_head: 5,
        }
    ));

    drop(slow_dirty);
    dirty.finish_recovery(8, 8);
    assert!(matches!(
        dirty.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::UnknownCommit,
            from_head: 8,
        }
    ));

    dirty.finish_recovery(8, 8);
    match dirty.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
        }
        _ => panic!("expected rev 10 to survive mid-recovery dirty cycle"),
    }
}

#[test]
fn test_commit_tracker_prev_bytes_budget() {
    let tracker = Arc::new(CommitTracker::new(0, 128 * 1024 * 1024));
    for rev in 1..=5i64 {
        let g = tracker.register_inflight(rev);
        g.complete(rev, make_batch(rev, 32, 1024 * 1024));
    }

    match tracker.poll_action(1024 * 1024, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 1);
            assert!(batches[0].bytes >= 1024 * 1024);
            let (total_bytes, _) = tracker.metrics_snapshot();
            assert!(total_bytes > batches[0].bytes);
            tracker.finish_drain(1);
        }
        _ => panic!("expected single prev-kv budgeted batch"),
    }

    let tight = Arc::new(CommitTracker::new(0, 600));
    for rev in 1..=2i64 {
        let g = tight.register_inflight(rev);
        g.complete(rev, make_batch(rev, 40, 204));
    }
    assert_eq!(tight.metrics_snapshot().0, 0);
    assert!(matches!(
        tight.poll_action(600, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::BufferOffload,
            from_head: 0,
        }
    ));

    let huge_prev = Arc::new(CommitTracker::new(0, 600));
    let g = huge_prev.register_inflight(1);
    g.complete(1, make_batch(1, 40, 804));
    assert_eq!(huge_prev.metrics_snapshot().0, 0);
    assert!(matches!(
        huge_prev.poll_action(600, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::BufferOffload,
            from_head: 0,
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_progress_and_batch_window() {
    let tracker = Arc::new(CommitTracker::new(10, 1024 * 1024));
    assert!(matches!(
        tracker.poll_action(1024, 15, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::AdvanceProgress { target: 15 }
    ));
    assert!(matches!(
        tracker.poll_action(1024, 15, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::AdvanceProgress { target: 15 }
    ));
    tracker.advance_head(15, true);

    let g_late = tracker.register_inflight(12);
    g_late.complete(12, make_batch(12, 16, 0));
    assert_eq!(tracker.metrics_snapshot().0, 0);
    assert!(matches!(
        tracker.poll_action(1024, 15, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Wait
    ));

    let t0 = Instant::now();
    let g_live = tracker.register_inflight(16);
    g_live.complete(18, make_batch(18, 32, 0));
    tokio::time::advance(Duration::from_millis(3)).await;
    assert!(matches!(
        tracker.poll_action(4096, 15, Duration::from_millis(10), Duration::from_millis(50)),
        CommitAction::WaitUntil(deadline) if deadline == t0 + Duration::from_millis(10)
    ));
    tokio::time::advance(Duration::from_millis(7)).await;
    assert!(matches!(
        tracker.poll_action(
            4096,
            15,
            Duration::from_millis(10),
            Duration::from_millis(50)
        ),
        CommitAction::Publish { .. }
    ));
    tracker.finish_drain(18);

    let g_prog = tracker.register_inflight(19);
    g_prog.complete(19, make_batch(19, 32, 0));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(
        tracker.poll_action(
            4096,
            20,
            Duration::from_millis(10),
            Duration::from_millis(50)
        ),
        CommitAction::Publish { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn test_commit_tracker_draining_lag_and_recovery() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));

    let g1 = tracker.register_inflight(6);
    g1.complete(6, make_batch(6, 32, 0));
    tokio::time::advance(Duration::from_millis(12)).await;
    let (bytes, lag) = tracker.metrics_snapshot();
    assert!(bytes > 0);
    assert_eq!(lag, Duration::from_millis(12));

    let drained_bytes =
        match tracker.poll_action(4096, 0, Duration::ZERO, Duration::from_millis(50)) {
            CommitAction::Publish { batches } => {
                assert_eq!(batches.len(), 1);
                batches[0].bytes
            }
            _ => panic!("expected Publish"),
        };

    tokio::time::advance(Duration::from_millis(33)).await;
    let (during_bytes, during_lag) = tracker.metrics_snapshot();
    assert_eq!(during_bytes, drained_bytes);
    assert_eq!(during_lag, Duration::from_millis(45));

    tracker.finish_drain(6);
    tokio::time::advance(Duration::from_millis(15)).await;
    assert_eq!(tracker.metrics_snapshot(), (0, Duration::ZERO));

    let g2 = tracker.register_inflight(7);
    g2.complete(8, make_batch(8, 32, 0));
    let g3 = tracker.register_inflight(9);
    g3.complete(10, make_batch(10, 32, 0));
    let g_bad = tracker.register_inflight(7);
    drop(g_bad);

    assert!(matches!(
        tracker.poll_action(4096, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::UnknownCommit,
            from_head: 6,
        }
    ));
    tracker.finish_recovery(8, 8);
    match tracker.poll_action(4096, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
            tracker.finish_drain(10);
        }
        _ => panic!("expected rev 10 after recovery pruned rev 8"),
    }
    assert_eq!(tracker.metrics_snapshot(), (0, Duration::ZERO));
}

#[test]
fn test_commit_tracker_advance_head() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let g_bad = tracker.register_inflight(6);
    drop(g_bad);
    tracker
        .register_inflight(7)
        .complete(8, make_batch(8, 32, 0));
    tracker
        .register_inflight(9)
        .complete(12, make_batch(12, 32, 0));

    tracker.advance_head(8, false);

    assert!(matches!(
        tracker.poll_action(4096, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::UnknownCommit,
            from_head: 8,
        }
    ));
    tracker.finish_recovery(8, 8);
    match tracker.poll_action(4096, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 12);
            tracker.finish_drain(12);
        }
        _ => panic!("expected rev 12 after advance_head pruned rev 8"),
    }
    assert_eq!(tracker.metrics_snapshot().0, 0);
}
