// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use bytes::Bytes;

use super::super::change_log::ChangeLogCache;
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
        .map(|_| ChangeRecord {
            op: OP_PUT,
            prev_commit,
            value_len,
            prev_value_len,
            key: Bytes::from_static(b"/registry/pods/default/p"),
        })
        .collect();
    RevisionGroup {
        revision,
        commit,
        changes,
    }
}

#[tokio::test]
async fn test_change_log_singleflight_self_and_post_prefix() {
    let cache = ChangeLogCache::new(0);
    let LogAccess::Load(guard) = cache.acquire(10, 100) else {
        panic!("expected leader")
    };
    let LogAccess::Wait(prefix) = cache.acquire(20, 90) else {
        panic!("expected prefix waiter")
    };
    let LogAccess::Wait(tail) = cache.acquire(50, 100) else {
        panic!("expected tail waiter")
    };
    let deadline = Instant::now() + std::time::Duration::from_secs(1);
    let guard = guard
        .publish(49, Arc::from([raw_row(1, b"/registry/pods/a")]))
        .unwrap();
    prefix.wait(deadline).await.unwrap();
    assert!(matches!(cache.acquire(20, 100), LogAccess::Cached(seg) if seg.end_rev == 49));
    let mut tail = std::pin::pin!(tail.wait(deadline));
    assert!(futures::poll!(&mut tail).is_pending());
    assert!(matches!(cache.acquire(50, 100), LogAccess::Wait(_)));
    drop(guard);
    tail.await.unwrap();

    let mut leaders = Vec::new();
    let mut waiters = Vec::new();
    for _ in 0..16 {
        match cache.acquire(50, 100) {
            LogAccess::Load(g) => leaders.push(g),
            LogAccess::Wait(waiter) => waiters.push(waiter),
            LogAccess::Cached(_) => panic!("canceled tail must not be cached"),
        }
    }
    assert_eq!(leaders.len(), 1);
    assert_eq!(waiters.len(), 15);
    assert!(
        leaders
            .pop()
            .unwrap()
            .publish(100, Arc::from([raw_row(2, b"/registry/pods/b")]))
            .is_none()
    );
    for waiter in waiters {
        waiter.wait(deadline).await.unwrap();
        assert!(matches!(cache.acquire(50, 100), LogAccess::Cached(seg) if seg.end_rev == 100));
    }
    cache.evict_compacted(60);
    assert!(matches!(cache.acquire(20, 100), LogAccess::Load(_)));
    assert!(matches!(cache.acquire(60, 100), LogAccess::Cached(_)));
}

#[tokio::test]
async fn test_change_log_disjoint_overlapping_grants() {
    let cache = ChangeLogCache::new(0);
    let LogAccess::Load(tail) = cache.acquire(50, 100) else {
        panic!("expected tail")
    };
    let LogAccess::Load(mid) = cache.acquire(30, 100) else {
        panic!("expected middle")
    };
    let LogAccess::Load(head) = cache.acquire(10, 100) else {
        panic!("expected head")
    };
    assert_eq!(tail.end(), 100);
    assert_eq!(mid.end(), 49);
    assert_eq!(head.end(), 29);
    let LogAccess::Wait(waiter) = cache.acquire(30, 100) else {
        panic!("middle is reserved")
    };
    assert!(tail.publish(100, Arc::from([])).is_none());
    assert!(head.publish(29, Arc::from([])).is_none());
    drop(mid);
    waiter
        .wait(Instant::now() + std::time::Duration::from_secs(1))
        .await
        .unwrap();
    let LogAccess::Load(hole) = cache.acquire(30, 100) else {
        panic!("expected hole")
    };
    assert_eq!(hole.end(), 49);
    cache.evict_compacted(101);
    assert!(hole.publish(49, Arc::from([])).is_none());
    assert_eq!(cache.total_bytes(), 0);
}

fn delete_group(revision: i64, prev_value_len: u32) -> RevisionGroup {
    let mut vs10 = [0u8; 10];
    vs10[..8].copy_from_slice(&revision.to_be_bytes());
    let commit = CommitVersion::from_vs10(&vs10);
    RevisionGroup {
        revision,
        commit,
        changes: vec![ChangeRecord {
            op: OP_DELETE,
            prev_commit: commit,
            value_len: 0,
            prev_value_len,
            key: Bytes::from_static(b"/registry/pods/default/p"),
        }],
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

#[test]
fn test_change_log_compact_floor() {
    let cache = ChangeLogCache::new(50);
    let LogAccess::Load(guard) = cache.acquire(10, 60) else {
        panic!("expected load")
    };
    let guard = guard.publish(49, Arc::from([])).unwrap();
    assert_eq!(cache.total_bytes(), 0);
    assert!(guard.publish(60, Arc::from([])).is_none());
    assert!(matches!(cache.acquire(50, 60), LogAccess::Cached(_)));
    cache.evict_compacted(70);
    cache.evict_compacted(55);
    let LogAccess::Load(guard) = cache.acquire(60, 69) else {
        panic!("expected load")
    };
    assert!(guard.publish(69, Arc::from([])).is_none());
    assert_eq!(cache.total_bytes(), 0);
}
