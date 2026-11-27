use super::*;

fn progress_pairs(msgs: Vec<StreamMsg>) -> Vec<(i64, i64)> {
    msgs.into_iter()
        .map(|msg| match msg {
            StreamMsg::Progress { watch_id, revision } => (watch_id, revision),
            _ => panic!("expected progress message"),
        })
        .collect()
}

#[test]
fn test_collect_ready_progress_msgs() {
    assert_eq!(
        progress_pairs(collect_ready_progress_msgs(10, std::iter::empty())),
        vec![(-1, 10)]
    );
    assert_eq!(
        progress_pairs(collect_ready_progress_msgs(
            10,
            [(0, 5, 12), (1, 10, 12)].into_iter(),
        )),
        vec![(-1, 12)]
    );
    assert_eq!(
        progress_pairs(collect_ready_progress_msgs(
            10,
            [(0, 5, 10), (1, 8, 15)].into_iter(),
        )),
        vec![(0, 10), (1, 15)]
    );
    assert_eq!(
        progress_pairs(collect_ready_progress_msgs(
            10,
            [(1, 5, 15), (2, 100, 10)].into_iter(),
        )),
        vec![(1, 15)]
    );
    assert_eq!(
        progress_pairs(collect_ready_progress_msgs(10, [(2, 100, 10)].into_iter(),)),
        Vec::new()
    );
}

#[test]
fn test_take_ready_progress_future_boundary() {
    let target = 100i64;
    assert!(
        take_ready_progress_from(target, [(1, 10, 100), (2, target + 1, 99)].into_iter(),)
            .is_none()
    );
    let ready_at_t_plus_1 =
        take_ready_progress_from(target, [(1, 10, 100), (2, target + 1, 100)].into_iter()).unwrap();
    assert_eq!(progress_pairs(ready_at_t_plus_1), vec![(-1, 100)]);

    let ready_at_t_plus_2 =
        take_ready_progress_from(target, [(1, 10, 100), (2, target + 2, 100)].into_iter()).unwrap();
    assert_eq!(progress_pairs(ready_at_t_plus_2), vec![(1, 100)]);
}

#[test]
fn test_progress_tracker_periodic_and_manual() {
    use std::collections::HashMap;
    use std::time::Duration;

    use bytes::Bytes;

    use crate::command::{KeySpan, WatchFilter};
    use crate::watcher::stream::{WatcherEntry, WatcherMode};

    let interval = Duration::from_millis(100);
    let mut tracker = ProgressTracker::new(interval);
    let t0 = tracker.last_periodic;

    let mut watchers = HashMap::new();
    watchers.insert(
        1,
        WatcherEntry {
            min_rev: 20,
            cur_rev: 10,
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"a")),
                prev_kv: false,
            },
            progress_notify: true,
            mode: WatcherMode::Synced,
        },
    );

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
