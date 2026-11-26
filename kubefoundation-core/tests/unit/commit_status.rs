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
    CommitBatch::new(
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
fn test_commit_status_dirty_merge() {
    let status = Arc::new(CommitStatus::new(10, 1024));
    let mut g1 = status.register_inflight(15);
    g1.set_in_commit(true);
    drop(g1);

    let mut inner = status.inner.lock().unwrap();
    let first_gen = inner.dirty_gen;
    inner.mark_dirty(DirtyReason::BufferOffload);
    assert_eq!(inner.dirty, Some(DirtyReason::UnknownCommit));
    assert!(inner.dirty_gen > first_gen);
}

#[test]
fn test_commit_status_failed_attempt() {
    let status = Arc::new(CommitStatus::new(5, 1024 * 1024));
    let mut failed = status.register_inflight(6);
    failed.set_in_commit(true);
    let ready = status.register_inflight(7);
    ready.complete(10, make_batch(10, 16, 0));

    failed.set_in_commit(false);
    match status.poll_action(1024, 0, Duration::from_millis(50), true) {
        CommitAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 10);
            status.finish_drain(10, bytes);
        }
        _ => panic!("expected publication before retry backoff completes"),
    }

    drop(failed);
    assert!(matches!(
        status.poll_action(1024, 10, Duration::from_millis(50), true),
        CommitAction::Wait
    ));
}

#[test]
fn test_commit_status_buffer_offload() {
    let status = Arc::new(CommitStatus::new(0, 300));
    let g1 = status.register_inflight(1);
    let b1 = make_batch(10, 64, 0);
    let b1_bytes = b1.buf_bytes;
    g1.complete(10, b1);
    let g2 = status.register_inflight(1);
    g2.complete(20, make_batch(20, 256, 0));

    let inner = status.inner.lock().unwrap();
    assert_eq!(inner.buffered.keys().copied().collect::<Vec<_>>(), vec![10]);
    assert_eq!(inner.buffered_bytes, b1_bytes);
    assert_eq!(inner.dirty, Some(DirtyReason::BufferOffload));
    drop(inner);

    assert!(matches!(
        status.poll_action(1024, 0, Duration::from_millis(50), true),
        CommitAction::Recover {
            reason: DirtyReason::BufferOffload,
            from_head: 0,
            ..
        }
    ));
}

#[test]
fn test_commit_status_stall_and_gen() {
    let status = Arc::new(CommitStatus::new(5, 1024 * 1024));
    let t0 = Instant::now();
    let mut slow_guard = status.register_inflight(6);
    let fast_guard = status.register_inflight(7);
    fast_guard.complete(10, make_batch(10, 16, 0));

    let later = t0 + Duration::from_millis(60);
    let action = {
        let mut inner = status.inner.lock().unwrap();
        let mut dropped = Discard::None;
        inner.poll_action(
            1024,
            0,
            Duration::from_millis(50),
            true,
            later,
            &mut dropped,
        )
    };
    let snap_gen = match action {
        CommitAction::Recover {
            snapshot_gen,
            reason,
            from_head,
        } => {
            assert_eq!(reason, DirtyReason::Stall);
            assert_eq!(from_head, 5);
            snapshot_gen
        }
        _ => panic!("expected stall recovery"),
    };

    slow_guard.set_in_commit(true);
    drop(slow_guard);

    let mut inner = status.inner.lock().unwrap();
    let mut dropped = Discard::None;
    inner.finish_recovery(snap_gen, 8, 8, later, &mut dropped);
    assert_eq!(inner.dirty, Some(DirtyReason::UnknownCommit));
    assert_eq!(inner.ordered_head, 8);
    assert_eq!(inner.barrier_floor, 9);
    assert!(inner.buffered.contains_key(&10));
}

#[test]
fn test_commit_status_partial_recovery_keeps_dirty() {
    let status = Arc::new(CommitStatus::new(5, 1024 * 1024));
    let mut g = status.register_inflight(6);
    g.set_in_commit(true);
    drop(g);

    let snap_gen = match status.poll_action(1024, 0, Duration::from_millis(50), true) {
        CommitAction::Recover { snapshot_gen, .. } => snapshot_gen,
        _ => panic!("expected Recover"),
    };
    status.finish_recovery(snap_gen, 7, 10);
    let inner = status.inner.lock().unwrap();
    assert_eq!(inner.ordered_head, 7);
    assert_eq!(inner.barrier_floor, 6);
    assert_eq!(inner.dirty, Some(DirtyReason::UnknownCommit));
}

#[test]
fn test_commit_status_drain_includes_prev_bytes() {
    let status = Arc::new(CommitStatus::new(0, 128 * 1024 * 1024));
    for rev in 1..=5i64 {
        let g = status.register_inflight(rev);
        g.complete(rev, make_batch(rev, 32, 1024 * 1024));
    }

    match status.poll_action(1024 * 1024, 0, Duration::from_millis(50), true) {
        CommitAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 1);
            assert!(bytes >= 1024 * 1024);
            let (total_bytes, _) = status.metrics_snapshot();
            assert_eq!(total_bytes, bytes + 4 * make_batch(2, 32, 0).buf_bytes);
            status.finish_drain(1, bytes);
        }
        _ => panic!("expected single prev-kv budgeted batch"),
    }

    let clean_guard = status.register_inflight(2);
    drop(clean_guard);
    assert!(matches!(
        status.poll_action(1024 * 1024, 0, Duration::from_millis(50), true),
        CommitAction::Publish { .. }
    ));

    let tight = Arc::new(CommitStatus::new(0, 600));
    for rev in 1..=3i64 {
        let g = tight.register_inflight(rev);
        g.complete(rev, make_batch(rev, 40, 204));
    }
    match tight.poll_action(600, 0, Duration::from_millis(50), true) {
        CommitAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 1);
            let (total_bytes, _) = tight.metrics_snapshot();
            assert!(total_bytes <= 600);
            tight.finish_drain(1, bytes);
        }
        _ => panic!("expected tight budget publish"),
    }
    assert_eq!(
        tight.inner.lock().unwrap().dirty,
        Some(DirtyReason::BufferOffload)
    );

    let wide = Arc::new(CommitStatus::new(0, 600));
    for rev in 1..=3i64 {
        let g = wide.register_inflight(rev);
        g.complete(rev, make_batch(rev, 40, 204));
    }
    match wide.poll_action(1500, 0, Duration::from_millis(50), true) {
        CommitAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            let (total_bytes, _) = wide.metrics_snapshot();
            assert!(total_bytes <= 600);
            wide.finish_drain(1, bytes);
        }
        _ => panic!("expected cap-bounded wide page drain"),
    }
    assert_eq!(
        wide.inner.lock().unwrap().dirty,
        Some(DirtyReason::BufferOffload)
    );

    let huge_prev = Arc::new(CommitStatus::new(0, 600));
    let g = huge_prev.register_inflight(1);
    g.complete(1, make_batch(1, 40, 804));
    match huge_prev.poll_action(600, 0, Duration::from_millis(50), true) {
        CommitAction::Recover { reason, .. } => {
            assert_eq!(reason, DirtyReason::BufferOffload);
            let (total_bytes, _) = huge_prev.metrics_snapshot();
            assert_eq!(total_bytes, 0);
        }
        _ => panic!("expected huge prev batch offload to Recover"),
    }
}

#[test]
fn test_commit_status_late_dedup_and_progress() {
    let status = Arc::new(CommitStatus::new(10, 1024 * 1024));
    assert!(matches!(
        status.poll_action(1024, 15, Duration::from_millis(50), true),
        CommitAction::AdvanceProgress { target: 15 }
    ));

    let g_late = status.register_inflight(12);
    g_late.complete(12, make_batch(12, 16, 0));
    assert_eq!(status.metrics_snapshot().0, 0);
    assert!(matches!(
        status.poll_action(1024, 15, Duration::from_millis(50), true),
        CommitAction::Wait
    ));

    let g_live = status.register_inflight(16);
    g_live.complete(18, make_batch(18, 32, 0));
    assert!(matches!(
        status.poll_action(4096, 15, Duration::from_millis(50), false),
        CommitAction::WaitBatch { .. }
    ));
    assert!(matches!(
        status.poll_action(4096, 20, Duration::from_millis(50), false),
        CommitAction::Publish { .. }
    ));
}

#[test]
fn test_commit_status_draining_lag_and_recovery_bytes() {
    let t0 = Instant::now();
    let status = Arc::new(CommitStatus::new(5, 1024 * 1024));

    let g1 = status.register_inflight(6);
    g1.complete(6, make_batch_at(6, 32, 0, t0));
    let (bytes, lag) = status.metrics_snapshot_at(t0 + Duration::from_millis(12));
    assert!(bytes > 0);
    assert_eq!(lag, Duration::from_millis(12));

    let drained_bytes = match status.poll_action(4096, 0, Duration::from_millis(50), true) {
        CommitAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            bytes
        }
        _ => panic!("expected Publish"),
    };

    let (during_bytes, during_lag) = status.metrics_snapshot_at(t0 + Duration::from_millis(45));
    assert_eq!(during_bytes, drained_bytes);
    assert_eq!(during_lag, Duration::from_millis(45));

    status.finish_drain(6, drained_bytes);
    assert_eq!(
        status.metrics_snapshot_at(t0 + Duration::from_millis(60)),
        (0, Duration::ZERO)
    );

    let g2 = status.register_inflight(7);
    g2.complete(8, make_batch_at(8, 32, 0, t0 + Duration::from_millis(70)));
    let g3 = status.register_inflight(9);
    g3.complete(10, make_batch_at(10, 32, 0, t0 + Duration::from_millis(75)));
    let mut g_bad = status.register_inflight(7);
    g_bad.set_in_commit(true);
    drop(g_bad);

    let snap_gen = match status.poll_action(4096, 0, Duration::from_millis(50), true) {
        CommitAction::Recover { snapshot_gen, .. } => snapshot_gen,
        _ => panic!("expected Recover"),
    };
    status.finish_recovery(snap_gen, 8, 8);
    let inner = status.inner.lock().unwrap();
    assert_eq!(inner.buffered.keys().copied().collect::<Vec<_>>(), vec![10]);
    assert_eq!(inner.buffered_bytes, make_batch(10, 32, 0).buf_bytes);
    assert!(inner.dirty.is_none());
    assert_eq!(inner.ordered_head, 8);
    assert_eq!(inner.barrier_floor, 9);
}
