// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use bytes::Bytes;

use super::super::change_log::ChangeLogCache;
use super::*;
use crate::layout::{OP_DELETE, OP_PUT};
use crate::rev::RevisionCodec;

fn raw_row(revision: i64, key: &'static [u8]) -> RawChangeRow {
    (
        RevisionCodec::new(100).to_commit(revision),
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
    let codec = RevisionCodec::new(100);
    let commit = codec.to_commit(revision);
    let prev_commit = if prev_value_len > 0 {
        codec.to_commit(revision - 1)
    } else {
        CommitVersion::ZERO
    };
    let changes = (0..count)
        .map(|_| ChangeRecord {
            op: OP_PUT,
            prev_commit,
            value_len,
            prev_value_len,
            key: Bytes::from_static(b"k"),
        })
        .collect();
    RevisionGroup {
        revision,
        commit,
        changes,
    }
}

#[tokio::test(start_paused = true)]
async fn test_change_log_partial_publication() {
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
    let row = raw_row(32, b"/registry/pods/a");
    let mut prefix = std::pin::pin!(prefix.wait(deadline));
    let mut tail = std::pin::pin!(tail.wait(deadline));
    assert!(futures::poll!(&mut prefix).is_pending());
    assert!(futures::poll!(&mut tail).is_pending());

    let guard = guard.publish(49, Arc::from([row.clone()])).unwrap();

    assert!(matches!(
        futures::poll!(&mut prefix),
        std::task::Poll::Ready(Ok(()))
    ));
    let LogAccess::Cached(segment) = cache.acquire(20, 100) else {
        panic!("missing published prefix")
    };
    assert_eq!(segment.end_rev, 49);
    assert_eq!(&*segment.rows, &[row]);
    assert!(futures::poll!(&mut tail).is_pending());
    assert!(matches!(cache.acquire(50, 100), LogAccess::Wait(_)));
    drop(guard);
    assert!(matches!(
        futures::poll!(&mut tail),
        std::task::Poll::Ready(Ok(()))
    ));
}

#[tokio::test(start_paused = true)]
async fn test_change_log_singleflight_after_cancellation() {
    let cache = ChangeLogCache::new(0);
    let LogAccess::Load(guard) = cache.acquire(10, 100) else {
        panic!("expected leader")
    };
    let tail = guard.publish(49, Arc::from([raw_row(32, b"a")])).unwrap();
    drop(tail);
    let deadline = Instant::now() + std::time::Duration::from_secs(1);
    let row = raw_row(70, b"b");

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
    let remaining = leaders
        .pop()
        .unwrap()
        .publish(100, Arc::from([row.clone()]));

    assert!(remaining.is_none());
    for waiter in waiters {
        waiter.wait(deadline).await.unwrap();
        let LogAccess::Cached(segment) = cache.acquire(50, 100) else {
            panic!("missing tail")
        };
        assert_eq!(segment.end_rev, 100);
        assert_eq!(&*segment.rows, std::slice::from_ref(&row));
    }
}

#[test]
fn test_change_log_compaction_preserves_overlapping_segment() {
    let cache = ChangeLogCache::new(0);
    let LogAccess::Load(guard) = cache.acquire(10, 100) else {
        panic!("expected leader")
    };
    let tail = guard.publish(49, Arc::from([raw_row(32, b"a")])).unwrap();
    let row = raw_row(70, b"b");
    tail.publish(100, Arc::from([row.clone()]));

    cache.evict_compacted(60);

    assert!(matches!(cache.acquire(20, 100), LogAccess::Load(_)));
    assert!(matches!(cache.acquire(60, 100), LogAccess::Cached(seg) if seg.rows.as_ref() == [row]));
}

#[tokio::test(start_paused = true)]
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

#[test]
fn test_hydration_window_byte_budget() {
    let cases = [
        (1_500_000, true, 0, false, 1),
        (1_500_000, true, 600_000, false, 0),
        (400_000, false, 0, false, 2),
        (400_000, true, 0, false, 1),
        (400_000, false, 0, true, 1),
    ];
    for (len, prev, used, single, expected) in cases {
        let groups: Vec<_> = (2..=9)
            .map(|rev| revision_group(rev, len, len, 1))
            .collect();

        let selected = select_hydration_window(&groups, prev, used, 1024 * 1024, single);

        assert_eq!(
            selected, expected,
            "len {len}, prev {prev}, used {used}, single {single}"
        );
    }
}

#[test]
fn test_hydration_exact_page() {
    let groups = [
        revision_group(1, 400_000, 0, 1),
        revision_group(2, 400_000, 0, 1),
    ];
    for (budget, expected) in [(800_194, 2), (800_193, 1)] {
        let selected = select_hydration_window(&groups, false, 0, budget, false);

        assert_eq!(selected, expected, "budget {budget}");
    }
}

#[test]
fn test_hydration_empty_previous_value() {
    let mut update = revision_group(2, 10, 0, 1);
    update.changes[0].prev_commit = RevisionCodec::new(100).to_commit(1);
    let groups = [revision_group(1, 0, 0, 1), update];

    let with_prev = select_hydration_window(&groups, true, 0, 240, false);
    let without_prev = select_hydration_window(&groups, false, 0, 240, false);

    assert_eq!(with_prev, 1);
    assert_eq!(without_prev, 2);
}

#[test]
fn test_hydration_delete_budget() {
    let groups: Vec<_> = (2..=5)
        .map(|rev| {
            let mut group = revision_group(rev, 0, 600_000, 1);
            group.changes[0].op = OP_DELETE;
            group
        })
        .collect();

    let without_prev = select_hydration_window(&groups, false, 0, 1024 * 1024, false);
    let with_prev = select_hydration_window(&groups, true, 0, 1024 * 1024, false);

    assert_eq!(without_prev, 4);
    assert_eq!(with_prev, 1);
}

#[test]
fn test_hydration_revision_atomicity() {
    let page_bytes = 1024 * 1024;
    let small: Vec<_> = (1..=WATCH_EVENT_CONCURRENCY as i64 + 1)
        .map(|rev| revision_group(rev, 1024, 0, 1))
        .collect();
    let multi = [
        revision_group(1, 1024, 0, WATCH_EVENT_CONCURRENCY + 8),
        revision_group(2, 1024, 0, 1),
    ];

    let empty = select_hydration_window(&[], false, 0, page_bytes, false);
    let limited = select_hydration_window(&small, false, 0, page_bytes, false);
    let complete = select_hydration_window(&multi, false, 0, page_bytes, false);

    assert_eq!(empty, 0);
    assert_eq!(limited, WATCH_EVENT_CONCURRENCY);
    assert_eq!(complete, 1);
}

#[test]
fn test_change_cursor_coverage() {
    for (start, expected) in [
        (9, None),
        (10, Some(10)),
        (15, Some(15)),
        (28, Some(28)),
        (29, Some(29)),
        (30, Some(30)),
        (31, None),
    ] {
        let groups: Arc<[_]> = Arc::from([
            revision_group(12, 16, 0, 1),
            revision_group(20, 16, 0, 1),
            revision_group(28, 16, 0, 1),
        ]);
        let retained = Arc::downgrade(&groups);
        let mut cur = ChangeCursor {
            start_floor: 10,
            covered_rev: 30,
            groups,
            next_group: 0,
        };

        cur.advance_to(start);
        cur.normalize();

        let covered: Vec<_> = (9..=31).filter(|&rev| cur.can_serve(rev)).collect();
        let expected: Vec<_> = expected.into_iter().flat_map(|first| first..=30).collect();
        assert_eq!(covered, expected, "start {start}");
        assert_eq!(
            retained.upgrade().is_some(),
            (10..=28).contains(&start),
            "start {start}"
        );
    }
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
