use super::*;

fn make_batch(revision: i64, events_bytes_hint: usize, prev_bytes: usize) -> CommitBatch {
    make_batch_at(revision, events_bytes_hint, prev_bytes, Instant::now())
}

fn make_batch_at(
    revision: i64,
    events_bytes_hint: usize,
    prev_bytes: usize,
    committed_at: Instant,
) -> CommitBatch {
    let key = bytes::Bytes::from(vec![b'k'; events_bytes_hint]);
    CommitBatch::for_test(
        revision,
        committed_at,
        prev_bytes,
        vec![PendingEvent {
            event: Event {
                kind: crate::command::EventType::Put,
                kv: crate::command::KeyValue {
                    key,
                    create_revision: 1,
                    mod_revision: revision,
                    version: 1,
                    value: bytes::Bytes::new(),
                    lease: 0,
                },
                prev_kv: None,
            },
            prev: None,
        }],
    )
}

#[test]
fn test_commit_tracker_dirty_merge() {
    let tracker = Arc::new(CommitTracker::new(10, 1024));
    let g1 = tracker.register_inflight(15);
    drop(g1);

    let mut inner = tracker.inner.lock().unwrap();
    inner.mark_dirty(DirtyReason::BufferOffload);
    assert_eq!(inner.pending_dirty, Some(DirtyReason::UnknownCommit));
    inner.mark_dirty(DirtyReason::HydrateFailed);
    assert_eq!(inner.pending_dirty, Some(DirtyReason::UnknownCommit));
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
        _ => panic!("expected publication before retry backoff completes"),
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

    let inner = tracker.inner.lock().unwrap();
    assert!(inner.buffered.is_empty());
    assert_eq!(inner.buffered_bytes, 0);
    assert_eq!(inner.pending_dirty, Some(DirtyReason::BufferOffload));
    drop(inner);

    assert!(matches!(
        tracker.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::BufferOffload,
            from_head: 0,
        }
    ));
    assert_eq!(tracker.inner.lock().unwrap().pending_dirty, None);
}

#[test]
fn test_commit_tracker_stall_and_mid_recovery_dirty() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let t0 = Instant::now();
    let slow_guard = tracker.register_inflight(6);
    let fast_guard = tracker.register_inflight(7);
    fast_guard.complete(10, make_batch(10, 16, 0));

    let later = t0 + Duration::from_millis(60);
    let action = {
        let mut inner = tracker.inner.lock().unwrap();
        inner.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50), later)
    };
    match action {
        CommitAction::Recover { reason, from_head } => {
            assert_eq!(reason, DirtyReason::Stall);
            assert_eq!(from_head, 5);
        }
        _ => panic!("expected stall recovery"),
    }
    assert_eq!(tracker.inner.lock().unwrap().pending_dirty, None);

    drop(slow_guard);

    let mut inner = tracker.inner.lock().unwrap();
    let mut dropped = Vec::new();
    inner.finish_recovery(8, 8, later, &mut dropped);
    assert_eq!(inner.pending_dirty, Some(DirtyReason::UnknownCommit));
    assert_eq!(inner.ordered_head, 8);
    assert_eq!(inner.barrier_floor, 9);
    assert!(inner.buffered.contains_key(&10));
}

#[test]
fn test_commit_tracker_stall_recovery_clean() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let t0 = Instant::now();
    let slow_guard = tracker.register_inflight(6);
    let fast_guard = tracker.register_inflight(7);
    fast_guard.complete(10, make_batch(10, 16, 0));

    let later = t0 + Duration::from_millis(60);
    let action = tracker.inner.lock().unwrap().poll_action(
        1024,
        0,
        Duration::ZERO,
        Duration::from_millis(50),
        later,
    );
    assert!(matches!(
        action,
        CommitAction::Recover {
            reason: DirtyReason::Stall,
            from_head: 5,
        }
    ));
    assert_eq!(tracker.inner.lock().unwrap().pending_dirty, None);

    tracker.finish_recovery(8, 8);
    assert_eq!(tracker.inner.lock().unwrap().pending_dirty, None);
    match tracker.poll_action(1024, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::WaitUntil(_) => {}
        _ => panic!("expected WaitUntil for shifted inflight slot"),
    }
    slow_guard.release();
}

#[test]
fn test_commit_tracker_drain_includes_prev_bytes() {
    let tracker = Arc::new(CommitTracker::new(0, 128 * 1024 * 1024));
    for rev in 1..=5i64 {
        let g = tracker.register_inflight(rev);
        g.complete(rev, make_batch(rev, 32, 1024 * 1024));
    }

    let unit_bytes = make_batch(2, 32, 1024 * 1024).bytes;
    match tracker.poll_action(1024 * 1024, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Publish { batches } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 1);
            let bytes = batches[0].bytes;
            assert!(bytes >= 1024 * 1024);
            let (total_bytes, _) = tracker.metrics_snapshot();
            assert_eq!(total_bytes, bytes + 4 * unit_bytes);
            tracker.finish_drain(1);
        }
        _ => panic!("expected single prev-kv budgeted batch"),
    }

    let clean_guard = tracker.register_inflight(2);
    clean_guard.release();
    assert!(matches!(
        tracker.poll_action(1024 * 1024, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Publish { .. }
    ));

    let tight = Arc::new(CommitTracker::new(0, 600));
    for rev in 1..=2i64 {
        let g = tight.register_inflight(rev);
        g.complete(rev, make_batch(rev, 40, 204));
    }
    assert_eq!(
        tight.inner.lock().unwrap().pending_dirty,
        Some(DirtyReason::BufferOffload)
    );
    assert_eq!(tight.metrics_snapshot().0, 0);
    let g3 = tight.register_inflight(3);
    g3.complete(3, make_batch(3, 40, 204));
    assert!(tight.metrics_snapshot().0 <= 600);
    match tight.poll_action(600, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Recover { reason, .. } => {
            assert_eq!(reason, DirtyReason::BufferOffload);
        }
        _ => panic!("expected tight budget offload to Recover"),
    }

    let huge_prev = Arc::new(CommitTracker::new(0, 600));
    let g = huge_prev.register_inflight(1);
    g.complete(1, make_batch(1, 40, 804));
    assert_eq!(
        huge_prev.inner.lock().unwrap().pending_dirty,
        Some(DirtyReason::BufferOffload)
    );
    match huge_prev.poll_action(600, 0, Duration::ZERO, Duration::from_millis(50)) {
        CommitAction::Recover { reason, .. } => {
            assert_eq!(reason, DirtyReason::BufferOffload);
            assert_eq!(huge_prev.metrics_snapshot().0, 0);
        }
        _ => panic!("expected huge prev batch offload to Recover"),
    }
}

#[test]
fn test_commit_tracker_late_dedup_and_progress() {
    let tracker = Arc::new(CommitTracker::new(10, 1024 * 1024));
    assert!(matches!(
        tracker.poll_action(1024, 15, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::AdvanceProgress { target: 15 }
    ));
    assert_eq!(tracker.inner.lock().unwrap().ordered_head, 10);
    tracker.advance_head(15, true);
    assert_eq!(tracker.inner.lock().unwrap().ordered_head, 15);

    let g_late = tracker.register_inflight(12);
    g_late.complete(12, make_batch(12, 16, 0));
    assert_eq!(tracker.metrics_snapshot().0, 0);
    assert!(matches!(
        tracker.poll_action(1024, 15, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Wait
    ));

    let t0 = Instant::now();
    let g_live = tracker.register_inflight(16);
    g_live.complete(18, make_batch_at(18, 32, 0, t0));
    let wait_action = tracker.inner.lock().unwrap().poll_action(
        4096,
        15,
        Duration::from_millis(10),
        Duration::from_millis(50),
        t0 + Duration::from_millis(3),
    );
    assert!(matches!(
        wait_action,
        CommitAction::WaitUntil(deadline) if deadline == t0 + Duration::from_millis(10)
    ));
    let ready_action = tracker.inner.lock().unwrap().poll_action(
        4096,
        15,
        Duration::from_millis(10),
        Duration::from_millis(50),
        t0 + Duration::from_millis(10),
    );
    assert!(matches!(ready_action, CommitAction::Publish { .. }));
    tracker.finish_drain(18);

    let g_prog = tracker.register_inflight(19);
    g_prog.complete(19, make_batch_at(19, 32, 0, t0));
    let prog_action = tracker.inner.lock().unwrap().poll_action(
        4096,
        20,
        Duration::from_millis(10),
        Duration::from_millis(50),
        t0 + Duration::from_millis(1),
    );
    assert!(matches!(prog_action, CommitAction::Publish { .. }));
}

#[test]
fn test_commit_tracker_draining_lag_and_recovery_bytes() {
    let t0 = Instant::now();
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));

    let g1 = tracker.register_inflight(6);
    g1.complete(6, make_batch_at(6, 32, 0, t0));
    let (bytes, lag) = tracker.metrics_snapshot_at(t0 + Duration::from_millis(12));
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

    let (during_bytes, during_lag) = tracker.metrics_snapshot_at(t0 + Duration::from_millis(45));
    assert_eq!(during_bytes, drained_bytes);
    assert_eq!(during_lag, Duration::from_millis(45));

    tracker.finish_drain(6);
    assert_eq!(
        tracker.metrics_snapshot_at(t0 + Duration::from_millis(60)),
        (0, Duration::ZERO)
    );

    let g2 = tracker.register_inflight(7);
    g2.complete(8, make_batch_at(8, 32, 0, t0 + Duration::from_millis(70)));
    let g3 = tracker.register_inflight(9);
    g3.complete(10, make_batch_at(10, 32, 0, t0 + Duration::from_millis(75)));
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
    let inner = tracker.inner.lock().unwrap();
    assert_eq!(inner.buffered.keys().copied().collect::<Vec<_>>(), vec![10]);
    assert_eq!(inner.buffered_bytes, make_batch(10, 32, 0).bytes);
    assert!(inner.pending_dirty.is_none());
    assert_eq!(inner.ordered_head, 8);
    assert_eq!(inner.barrier_floor, 9);
}

#[test]
fn test_commit_tracker_abort_drain() {
    let tracker = Arc::new(CommitTracker::new(0, 1024 * 1024));
    let b1 = make_batch(1, 32, 4096);
    let b2 = make_batch(2, 32, 4096);
    let b2_bytes = b2.bytes;

    tracker.register_inflight(1).complete(1, b1);
    tracker.register_inflight(2).complete(2, b2);

    assert!(matches!(
        tracker.poll_action(5000, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Publish { batches } if batches.len() == 1 && batches[0].revision == 1
    ));

    tracker.abort_drain(DirtyReason::HydrateFailed);
    {
        let inner = tracker.inner.lock().unwrap();
        assert!(inner.in_publish.is_none());
        assert_eq!(inner.pending_dirty, Some(DirtyReason::HydrateFailed));
        assert_eq!(inner.buffered.len(), 1);
        assert_eq!(inner.buffered_bytes, b2_bytes);
    }

    assert!(matches!(
        tracker.poll_action(5000, 0, Duration::ZERO, Duration::from_millis(50)),
        CommitAction::Recover {
            reason: DirtyReason::HydrateFailed,
            from_head: 0,
        }
    ));
    assert_eq!(tracker.inner.lock().unwrap().pending_dirty, None);
}

#[test]
fn test_commit_tracker_advance_head() {
    let tracker = Arc::new(CommitTracker::new(5, 1024 * 1024));
    let g_bad = tracker.register_inflight(6);
    drop(g_bad);
    let b8 = make_batch(8, 32, 0);
    let b12 = make_batch(12, 32, 0);
    let b12_bytes = b12.bytes;
    tracker.register_inflight(7).complete(8, b8);
    tracker.register_inflight(9).complete(12, b12);

    tracker.advance_head(8, false);

    let inner = tracker.inner.lock().unwrap();
    assert_eq!(inner.ordered_head, 8);
    assert_eq!(inner.pending_dirty, Some(DirtyReason::UnknownCommit));
    assert_eq!(inner.buffered.keys().copied().collect::<Vec<_>>(), vec![12]);
    assert_eq!(inner.buffered_bytes, b12_bytes);
}
