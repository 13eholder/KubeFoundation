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
