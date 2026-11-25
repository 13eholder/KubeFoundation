use super::*;

fn progress_pairs(msgs: Vec<StreamMsg>) -> Vec<(i64, i64)> {
    msgs.into_iter()
        .map(|msg| match msg {
            StreamMsg::Progress { id, revision } => (id, revision),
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
