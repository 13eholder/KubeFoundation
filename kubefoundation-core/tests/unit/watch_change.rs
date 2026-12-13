use std::sync::Arc;

use bytes::Bytes;

use super::*;
use crate::layout::{OP_DELETE, OP_PUT};

fn raw_row(ver: i64, key: &'static [u8]) -> RawChangeRow {
    let mut vs10 = [0u8; 10];
    vs10[..8].copy_from_slice(&ver.to_be_bytes());
    (
        CommitVersion::from_vs10(&vs10),
        0,
        ChangeRecord {
            op: OP_PUT,
            prev_tombstone: true,
            prev_commit: CommitVersion::ZERO,
            value_len: 0,
            prev_value_len: 0,
            key: Bytes::from_static(key),
        },
    )
}

fn revision_group(
    revision: i64,
    value_len: u32,
    prev_value_len: u32,
    count: usize,
) -> RevisionGroup {
    let mut vs10 = [0u8; 10];
    vs10[..8].copy_from_slice(&revision.to_be_bytes());
    let commit = CommitVersion::from_vs10(&vs10);
    let prev_commit = if prev_value_len > 0 {
        commit
    } else {
        CommitVersion::ZERO
    };
    let changes = (0..count)
        .map(|_| {
            (
                commit,
                ChangeRecord {
                    op: OP_PUT,
                    prev_tombstone: prev_value_len == 0,
                    prev_commit,
                    value_len,
                    prev_value_len,
                    key: Bytes::from_static(b"/registry/pods/default/p"),
                },
            )
        })
        .collect();
    RevisionGroup { revision, changes }
}

#[tokio::test]
async fn test_change_log_singleflight_self_and_post_prefix() {
    let cache = ChangeLogCache::new();

    let guard = match cache.resolve_step(10, 100, 0) {
        StepAccess::Leader(guard) => guard,
        _ => panic!("cold cache must elect leader"),
    };
    let slot = FlightSlot::new(Some(guard));
    assert_eq!(slot.granted_end_for(10), Some(100));
    assert_eq!(slot.granted_end_for(50), Some(100));
    assert_eq!(slot.granted_end_for(100), Some(100));
    assert_eq!(slot.granted_end_for(101), None);

    let mut peer_rx = match cache.resolve_step(50, 100, 0) {
        StepAccess::Wait(rx) => rx,
        _ => panic!("peer inside leader range must wait"),
    };
    assert!(!*peer_rx.borrow());

    let seg1: Arc<[RawChangeRow]> = Arc::from(vec![raw_row(1, b"/registry/pods/a")]);
    cache.insert(10, 49, seg1, 0);
    assert_eq!(slot.granted_end_for(50), Some(100));

    slot.finish();
    wait_flag(&mut peer_rx).await;

    for _ in 0..8 {
        match cache.resolve_step(10, 100, 0) {
            StepAccess::Segment(seg) => assert_eq!(seg.end_rev, 49),
            _ => panic!("prefix must hit cached segment"),
        }
    }

    let mut leaders = Vec::new();
    let mut waiters = Vec::new();
    for _ in 0..16 {
        match cache.resolve_step(50, 100, 0) {
            StepAccess::Leader(g) => leaders.push(g),
            StepAccess::Wait(rx) => waiters.push(rx),
            StepAccess::Segment(_) => panic!("uncached tail must not hit segment"),
        }
    }
    assert_eq!(leaders.len(), 1);
    assert_eq!(waiters.len(), 15);

    let seg2: Arc<[RawChangeRow]> = Arc::from(vec![raw_row(2, b"/registry/pods/b")]);
    cache.insert(50, 100, seg2, 0);
    drop(leaders);

    for mut rx in waiters {
        wait_flag(&mut rx).await;
        match cache.resolve_step(50, 100, 0) {
            StepAccess::Segment(seg) => assert_eq!(seg.end_rev, 100),
            _ => panic!("waiter after leader finish must hit cached tail"),
        }
    }

    cache.evict_compacted(60);
    assert!(cache.find_covering(20, 60).is_none());
    assert!(cache.find_covering(60, 60).is_some());
}

#[tokio::test]
async fn test_change_log_disjoint_overlapping_grants() {
    let cache = ChangeLogCache::new();

    let g_tail = match cache.resolve_step(50, 100, 0) {
        StepAccess::Leader(g) => g,
        _ => panic!("expected leader for [50, 100]"),
    };
    assert_eq!((g_tail.start_rev, g_tail.target_rev), (50, 100));

    let g_mid = match cache.resolve_step(30, 100, 0) {
        StepAccess::Leader(g) => g,
        _ => panic!("expected clamped leader for [30, 49]"),
    };
    assert_eq!((g_mid.start_rev, g_mid.target_rev), (30, 49));

    let g_head = match cache.resolve_step(10, 100, 0) {
        StepAccess::Leader(g) => g,
        _ => panic!("expected clamped leader for [10, 29]"),
    };
    assert_eq!((g_head.start_rev, g_head.target_rev), (10, 29));

    let slot_head = FlightSlot::new(Some(g_head));
    assert_eq!(slot_head.granted_end_for(10), Some(29));
    assert_eq!(slot_head.granted_end_for(30), None);

    cache.insert(10, 29, Arc::from(vec![raw_row(1, b"/registry/pods/h")]), 0);
    slot_head.finish();

    let mut wait_mid = match cache.resolve_step(30, 100, 0) {
        StepAccess::Wait(rx) => rx,
        _ => panic!("must wait on in-flight [30, 49]"),
    };
    cache.insert(50, 100, Arc::from(vec![raw_row(3, b"/registry/pods/t")]), 0);
    drop(g_tail);

    cache.insert(30, 49, Arc::from(vec![raw_row(2, b"/registry/pods/m")]), 0);
    drop(g_mid);
    wait_flag(&mut wait_mid).await;

    let cache2 = ChangeLogCache::new();
    cache2.insert(60, 100, Arc::from(vec![raw_row(4, b"/registry/pods/s")]), 0);
    let g_before_cached = match cache2.resolve_step(20, 100, 0) {
        StepAccess::Leader(g) => g,
        _ => panic!("expected hole leader before cached suffix"),
    };
    assert_eq!(
        (g_before_cached.start_rev, g_before_cached.target_rev),
        (20, 59)
    );
}

fn delete_group(revision: i64, prev_value_len: u32) -> RevisionGroup {
    let mut vs10 = [0u8; 10];
    vs10[..8].copy_from_slice(&revision.to_be_bytes());
    let commit = CommitVersion::from_vs10(&vs10);
    RevisionGroup {
        revision,
        changes: vec![(
            commit,
            ChangeRecord {
                op: OP_DELETE,
                prev_tombstone: false,
                prev_commit: commit,
                value_len: 0,
                prev_value_len,
                key: Bytes::from_static(b"/registry/pods/default/p"),
            },
        )],
    }
}

#[test]
fn test_hydration_window_byte_budget() {
    assert_eq!(select_hydration_window(&[], false, 0, 1024, false), 0);

    let page_bytes = 1024 * 1024;
    let large_groups: Vec<RevisionGroup> = (1..=8)
        .map(|rev| revision_group(rev, 1_500_000, 1_500_000, 1))
        .collect();
    assert_eq!(
        select_hydration_window(&large_groups, true, 0, page_bytes, false),
        1
    );
    assert_eq!(
        select_hydration_window(&large_groups, true, 600_000, page_bytes, false),
        0
    );

    let mid_groups: Vec<RevisionGroup> = (1..=8)
        .map(|rev| revision_group(rev, 400_000, 400_000, 1))
        .collect();
    assert_eq!(
        select_hydration_window(&mid_groups, false, 0, page_bytes, false),
        2
    );
    assert_eq!(
        select_hydration_window(&mid_groups, true, 0, page_bytes, false),
        1
    );
    assert_eq!(
        select_hydration_window(&mid_groups, false, 0, page_bytes, true),
        1
    );

    let exact_one = mid_groups[0].estimated_bytes(false);
    assert_eq!(
        select_hydration_window(&mid_groups, false, 0, exact_one * 2, false),
        2
    );
    assert_eq!(
        select_hydration_window(&mid_groups, false, 0, exact_one * 2 - 1, false),
        1
    );

    let del_groups: Vec<RevisionGroup> = (1..=4).map(|rev| delete_group(rev, 600_000)).collect();
    assert_eq!(
        select_hydration_window(&del_groups, false, 0, page_bytes, false),
        4
    );
    assert_eq!(
        select_hydration_window(&del_groups, true, 0, page_bytes, false),
        1
    );

    let small_groups: Vec<RevisionGroup> = (1..=40)
        .map(|rev| revision_group(rev, 1024, 0, 1))
        .collect();
    assert_eq!(
        select_hydration_window(&small_groups, false, 0, page_bytes, false),
        WATCH_EVENT_CONCURRENCY
    );

    let multi_event_rev = vec![
        revision_group(1, 1024, 0, WATCH_EVENT_CONCURRENCY + 8),
        revision_group(2, 1024, 0, 1),
    ];
    assert_eq!(
        select_hydration_window(&multi_event_rev, false, 0, page_bytes, false),
        1
    );
}

#[test]
fn test_change_cursor_state_transitions() {
    let mut cur = ChangeCursor {
        start_floor: 10,
        covered_rev: 30,
        groups: Arc::from(vec![
            revision_group(12, 16, 0, 1),
            revision_group(20, 16, 0, 1),
            revision_group(28, 16, 0, 1),
        ]),
        next_group: 0,
    };
    assert!(!cur.can_serve(9));
    assert!(cur.can_serve(10));
    assert!(cur.can_serve(30));
    assert!(!cur.can_serve(31));

    cur.advance_to(15);
    assert_eq!(cur.start_floor, 15);
    assert_eq!(cur.next_group, 1);
    cur.normalize();
    assert_eq!(cur.groups.len(), 3);

    cur.advance_to(29);
    assert_eq!(cur.next_group, 3);
    cur.normalize();
    assert!(cur.groups.is_empty());
    assert_eq!(cur.next_group, 0);
    assert!(cur.can_serve(30));

    cur.advance_to(31);
    assert_eq!(cur.start_floor, 0);
    assert_eq!(cur.covered_rev, 0);
    assert!(cur.groups.is_empty());
}
