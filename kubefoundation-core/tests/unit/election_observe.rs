// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::time::{Instant, advance};

use super::Observation;
use crate::layout::{LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, LeaderEpochRecord};

fn active() -> LeaderEpochRecord {
    LeaderEpochRecord {
        epoch: 7,
        owner: [1; 16],
        lease_ms: 500,
        state: LEADER_STATE_ACTIVE,
    }
}

#[tokio::test(start_paused = true)]
async fn test_heartbeat_deadline() {
    let record = active();
    let owner = [2; 16];
    let start = Instant::now();
    let (first, deadline) = Observation::wait_deadline(None, &record, 1, owner, 300).unwrap();

    advance(Duration::from_millis(499)).await;
    let (same, unchanged) =
        Observation::wait_deadline(Some(first), &record, 1, owner, 300).unwrap();
    advance(Duration::from_millis(1)).await;
    let expired = Observation::wait_deadline(Some(same), &record, 1, owner, 300);

    assert_eq!(deadline, start + Duration::from_millis(500));
    assert_eq!(unchanged, deadline);
    assert!(expired.is_none());
}

#[tokio::test(start_paused = true)]
async fn test_heartbeat_progress() {
    let record = active();
    let owner = [2; 16];
    let (first, _) = Observation::wait_deadline(None, &record, 1, owner, 300).unwrap();
    advance(Duration::from_millis(500)).await;

    for (epoch, seq, lease_ms, expected_ms) in [(7, 2, 600, 600), (8, 1, 300, 500)] {
        let next = LeaderEpochRecord { epoch, ..record };

        let (_, deadline) =
            Observation::wait_deadline(Some(first), &next, seq, owner, lease_ms).unwrap();

        assert_eq!(
            deadline,
            Instant::now() + Duration::from_millis(expected_ms)
        );
    }
}

#[test]
fn test_immediate_campaign() {
    let record = active();
    let vacant = LeaderEpochRecord {
        state: LEADER_STATE_VACANT,
        ..record
    };

    for (leader, owner) in [(record, record.owner), (vacant, [2; 16])] {
        let wait = Observation::wait_deadline(None, &leader, 1, owner, 300);

        assert!(wait.is_none(), "{leader:?}");
    }
}
