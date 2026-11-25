use super::*;

fn make_batch(revision: i64, events_bytes_hint: usize, prev_bytes: usize) -> CommitBatch {
    let key = bytes::Bytes::from(vec![b'k'; events_bytes_hint]);
    CommitBatch {
        commit: CommitVersion::ZERO,
        revision,
        committed_at: Instant::now(),
        prev_bytes,
        events: vec![(
            Event {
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
            CommitVersion::ZERO,
        )],
    }
}

#[test]
fn test_commit_status_dirty_merge() {
    let status = Arc::new(CommitStatus::new(10, 1024));
    let mut g1 = status.register_inflight(15);
    g1.set_in_commit(true);
    drop(g1);

    let mut inner = status.inner.lock().unwrap();
    let first_gen = inner.dirty_gen;
    inner.mark_dirty(12, DirtyKind::SweepOnly, DirtyReason::BufferOffload);
    let dirty = inner.dirty.unwrap();
    assert_eq!(dirty.kind, DirtyKind::NeedBarrier);
    assert_eq!(dirty.from, 12);
    assert!(inner.dirty_gen > first_gen);
}

#[test]
fn test_commit_status_buffer_offload() {
    let status = Arc::new(CommitStatus::new(0, 300));
    let g1 = status.register_inflight(1);
    g1.complete(10, make_batch(10, 64, 0));
    let g2 = status.register_inflight(1);
    g2.complete(20, make_batch(20, 256, 0));

    let inner = status.inner.lock().unwrap();
    assert_eq!(inner.buffered.keys().copied().collect::<Vec<_>>(), vec![10]);
    let dirty = inner.dirty.unwrap();
    assert_eq!(dirty.kind, DirtyKind::SweepOnly);
    assert_eq!(dirty.from, 20);
    assert_eq!(dirty.reason, DirtyReason::BufferOffload);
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
        inner.poll_action(1024, 0, Duration::from_millis(50), true, later)
    };
    let snap_gen = match action {
        PublisherAction::Recover {
            snapshot_gen,
            kind,
            reason,
            ..
        } => {
            assert_eq!(kind, DirtyKind::SweepOnly);
            assert_eq!(reason, DirtyReason::Stall);
            snapshot_gen
        }
        _ => panic!("expected stall recovery"),
    };

    slow_guard.set_in_commit(true);
    drop(slow_guard);

    let mut inner = status.inner.lock().unwrap();
    inner.finish_recovery(snap_gen, 8, false, later);
    let dirty = inner.dirty.expect("concurrent NeedBarrier must remain");
    assert_eq!(dirty.kind, DirtyKind::NeedBarrier);
    assert!(inner.buffered.contains_key(&10));
}

#[test]
fn test_commit_status_drain_includes_prev_bytes() {
    let status = Arc::new(CommitStatus::new(0, 128 * 1024 * 1024));
    for rev in 1..=5i64 {
        let g = status.register_inflight(rev);
        g.complete(rev, make_batch(rev, 32, 1024 * 1024));
    }

    match status.poll_action(1024 * 1024, 0, Duration::from_millis(50), true) {
        PublisherAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 1);
            assert!(bytes >= 1024 * 1024);
            let (total_bytes, _) = status.metrics_snapshot();
            assert_eq!(total_bytes, bytes + 4 * batch_bytes(&make_batch(2, 32, 0)));
            status.finish_drain(1, bytes);
        }
        _ => panic!("expected single prev-kv budgeted batch"),
    }

    let clean_guard = status.register_inflight(2);
    drop(clean_guard);
    assert!(matches!(
        status.poll_action(1024 * 1024, 0, Duration::from_millis(50), true),
        PublisherAction::Publish { .. }
    ));

    let tight = Arc::new(CommitStatus::new(0, 600));
    for rev in 1..=3i64 {
        let g = tight.register_inflight(rev);
        g.complete(rev, make_batch(rev, 40, 204));
    }
    match tight.poll_action(600, 0, Duration::from_millis(50), true) {
        PublisherAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].revision, 1);
            let (total_bytes, _) = tight.metrics_snapshot();
            assert!(total_bytes <= 600);
            tight.finish_drain(1, bytes);
        }
        _ => panic!("expected tight budget publish"),
    }
    let tight_inner = tight.inner.lock().unwrap();
    let dirty = tight_inner.dirty.expect("tail must offload into SweepOnly");
    assert_eq!(dirty.kind, DirtyKind::SweepOnly);
    assert_eq!(dirty.from, 2);

    let wide = Arc::new(CommitStatus::new(0, 600));
    for rev in 1..=3i64 {
        let g = wide.register_inflight(rev);
        g.complete(rev, make_batch(rev, 40, 204));
    }
    match wide.poll_action(1500, 0, Duration::from_millis(50), true) {
        PublisherAction::Publish { batches, bytes } => {
            assert_eq!(batches.len(), 1);
            let (total_bytes, _) = wide.metrics_snapshot();
            assert!(total_bytes <= 600);
            wide.finish_drain(1, bytes);
        }
        _ => panic!("expected cap-bounded wide page drain"),
    }
    let wide_dirty = wide
        .inner
        .lock()
        .unwrap()
        .dirty
        .expect("wide page tail offload");
    assert_eq!(wide_dirty.kind, DirtyKind::SweepOnly);
    assert_eq!(wide_dirty.from, 2);

    let huge_prev = Arc::new(CommitStatus::new(0, 600));
    let g = huge_prev.register_inflight(1);
    g.complete(1, make_batch(1, 40, 804));
    match huge_prev.poll_action(600, 0, Duration::from_millis(50), true) {
        PublisherAction::Recover { kind, reason, .. } => {
            assert_eq!(kind, DirtyKind::SweepOnly);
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
        PublisherAction::AdvanceProgress { target: 15 }
    ));

    let g_late = status.register_inflight(12);
    g_late.complete(12, make_batch(12, 16, 0));
    assert!(matches!(
        status.poll_action(1024, 15, Duration::from_millis(50), true),
        PublisherAction::Wait
    ));

    let g_live = status.register_inflight(16);
    g_live.complete(18, make_batch(18, 32, 0));
    assert!(matches!(
        status.poll_action(4096, 15, Duration::from_millis(50), false),
        PublisherAction::WaitBatch { .. }
    ));
    assert!(matches!(
        status.poll_action(4096, 20, Duration::from_millis(50), false),
        PublisherAction::Publish { .. }
    ));
}
