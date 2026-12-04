use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant as TokioInstant;

use super::*;
use crate::command::{KeySpan, WatchFilter};
use crate::watcher::stream::{WatcherEntry, WatcherMode};

fn progress_pairs(msgs: Vec<StreamMsg>) -> Vec<(i64, i64)> {
    msgs.into_iter()
        .map(|msg| match msg {
            StreamMsg::Progress { watch_id, revision } => (watch_id, revision),
            _ => panic!("expected progress message"),
        })
        .collect()
}

fn watcher(min_rev: i64, cur_rev: i64, progress_notify: bool) -> WatcherEntry {
    WatcherEntry {
        min_rev,
        cur_rev,
        filter: WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(b"a")),
            prev_kv: false,
        },
        progress_notify,
        mode: WatcherMode::Synced,
    }
}

fn watchers_from(entries: &[(i64, i64, i64)]) -> HashMap<i64, WatcherEntry> {
    entries
        .iter()
        .map(|&(id, min_rev, cur_rev)| (id, watcher(min_rev, cur_rev, false)))
        .collect()
}

#[test]
fn test_progress_manual_broadcast_and_future_boundary() {
    let now = TokioInstant::now();
    let interval = Duration::from_secs(60);

    let run_manual = |target: i64, entries: &[(i64, i64, i64)]| -> Option<Vec<(i64, i64)>> {
        let mut tracker = ProgressTracker::new(interval);
        let watchers = watchers_from(entries);
        tracker.request_manual(target);
        let msgs = tracker.collect_ready(target, now, &watchers);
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

#[tokio::test(start_paused = true)]
async fn test_progress_periodic_and_manual_queue() {
    let interval = Duration::from_millis(100);
    let t0 = TokioInstant::now();
    let mut tracker = ProgressTracker::new(interval);

    let mut watchers = HashMap::new();
    watchers.insert(1, watcher(20, 10, true));

    let t1 = t0 + interval;
    assert!(tracker.collect_ready(10, t1, &watchers).is_empty());
    assert_eq!(tracker.next_periodic_deadline(true), Some(t1 + interval));

    watchers.get_mut(&1).unwrap().cur_rev = 25;
    let t2 = t1 + Duration::from_millis(5);
    assert_eq!(
        progress_pairs(tracker.collect_ready(25, t2, &watchers)),
        vec![(1, 25)]
    );
    assert_eq!(tracker.next_periodic_deadline(true), Some(t2 + interval));
    assert!(
        tracker
            .collect_ready(25, t2 + Duration::from_millis(1), &watchers)
            .is_empty()
    );

    tracker.request_manual(25);
    assert_eq!(
        progress_pairs(tracker.collect_ready(25, t2 + Duration::from_millis(2), &watchers)),
        vec![(-1, 25)]
    );

    watchers.get_mut(&1).unwrap().cur_rev = 90;
    tracker.request_manual(100);
    tracker.request_manual(110);
    tracker.request_manual(120);
    assert!(
        tracker
            .collect_ready(90, t2 + Duration::from_millis(3), &watchers)
            .is_empty()
    );
    watchers.get_mut(&1).unwrap().cur_rev = 100;
    assert_eq!(
        progress_pairs(tracker.collect_ready(100, t2 + Duration::from_millis(4), &watchers)),
        vec![(-1, 100)]
    );
    assert!(tracker.has_pending_manual());
    watchers.get_mut(&1).unwrap().cur_rev = 125;
    assert_eq!(
        progress_pairs(tracker.collect_ready(125, t2 + Duration::from_millis(5), &watchers)),
        vec![(-1, 125)]
    );
    assert!(!tracker.has_pending_manual());
}
