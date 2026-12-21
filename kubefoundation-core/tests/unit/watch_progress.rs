// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use bytes::Bytes;

use super::*;
use crate::command::{KeySpan, WatchFilter};
use crate::watcher::state::{WatcherEntry, WatcherMode};

fn progress_pairs(msgs: Vec<StreamMsg>) -> Vec<(i64, i64)> {
    msgs.into_iter()
        .map(|msg| match msg {
            StreamMsg::Progress { watch_id, revision } => (watch_id, revision),
            _ => panic!("expected progress message"),
        })
        .collect()
}

fn watcher(min_rev: i64, cur_rev: i64, progress_notify: bool) -> WatcherEntry {
    WatcherEntry::new(
        min_rev,
        cur_rev,
        WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(b"a")),
            prev_kv: false,
        },
        progress_notify,
        1,
        WatcherMode::Synced,
    )
}

fn watchers_from(entries: &[(i64, i64, i64)]) -> HashMap<i64, WatcherEntry> {
    entries
        .iter()
        .map(|&(id, min_rev, cur_rev)| (id, watcher(min_rev, cur_rev, false)))
        .collect()
}

#[test]
fn test_progress_manual_broadcast_and_future_boundary() {
    let run_manual = |target: i64, entries: &[(i64, i64, i64)]| -> Option<Vec<(i64, i64)>> {
        let mut tracker = ProgressTracker::new();
        let watchers = watchers_from(entries);
        tracker.request_manual(target);
        let msgs = tracker.collect_ready(&watchers);
        if tracker.has_pending_manual() {
            assert!(msgs.is_empty());
            None
        } else {
            Some(progress_pairs(msgs))
        }
    };

    assert_eq!(run_manual(10, &[]), Some(vec![(-1, 10)]));
    assert_eq!(
        run_manual(10, &[(0, 5, 12), (1, 10, 12)]),
        Some(vec![(-1, 12)])
    );
    assert_eq!(
        run_manual(10, &[(1, 8, 15), (0, 5, 10)]),
        Some(vec![(0, 10), (1, 15)])
    );
    assert_eq!(
        run_manual(10, &[(1, 5, 15), (2, 100, 10)]),
        Some(vec![(1, 15)])
    );
    assert_eq!(run_manual(10, &[(2, 100, 10)]), Some(Vec::new()));

    let target = 100i64;
    assert_eq!(
        run_manual(target, &[(1, 10, 100), (2, target + 1, 99)]),
        None
    );
    assert_eq!(
        run_manual(target, &[(1, 10, 100), (2, target + 1, 100)]),
        Some(vec![(-1, 100)])
    );
    assert_eq!(
        run_manual(target, &[(1, 10, 100), (2, target + 2, 100)]),
        Some(vec![(1, 100)])
    );
}

#[test]
fn test_progress_manual_queue() {
    let mut tracker = ProgressTracker::new();
    let mut watchers = watchers_from(&[(1, 20, 90)]);
    for target in [100, 120, 110] {
        tracker.request_manual(target);
    }

    let mut advance = |revision| {
        watchers.get_mut(&1).unwrap().cur_rev = revision;
        progress_pairs(tracker.collect_ready(&watchers))
    };
    let before = advance(99);
    let first = advance(100);
    let intermediate = advance(119);
    let latest = advance(120);
    let after = advance(125);

    assert!(before.is_empty());
    assert_eq!(first, [(-1, 100)]);
    assert!(intermediate.is_empty());
    assert_eq!(latest, [(-1, 120)]);
    assert!(after.is_empty());
    assert!(!tracker.has_pending_manual());
}

#[test]
fn test_progress_coalesces_ready_requests() {
    let mut tracker = ProgressTracker::new();
    let watchers = watchers_from(&[(1, 20, 125)]);
    tracker.request_manual(100);
    tracker.request_manual(110);
    tracker.request_manual(120);

    let messages = tracker.collect_ready(&watchers);

    assert_eq!(progress_pairs(messages), [(-1, 125)]);
    assert!(!tracker.has_pending_manual());
}
