// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::time::{Instant, advance};

use super::Observation;
use crate::layout::{LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, LeaderEpochRecord};

#[tokio::test(start_paused = true)]
async fn test_heartbeat_deadline() {
    let record = LeaderEpochRecord {
        epoch: 7,
        owner: [1; 16],
        lease_ms: 500,
        state: LEADER_STATE_ACTIVE,
    };
    let owner = [2; 16];
    let start = Instant::now();
    let (first, deadline) = Observation::wait_deadline(None, &record, 1, owner, 300).unwrap();
    assert_eq!(deadline, start + Duration::from_millis(500));
    advance(Duration::from_millis(499)).await;
    let (same, unchanged) =
        Observation::wait_deadline(Some(first), &record, 1, owner, 300).unwrap();
    assert_eq!(unchanged, deadline);
    advance(Duration::from_millis(1)).await;
    assert!(Observation::wait_deadline(Some(same), &record, 1, owner, 300).is_none());

    let (_, renewed) = Observation::wait_deadline(Some(same), &record, 2, owner, 600).unwrap();
    assert_eq!(renewed, Instant::now() + Duration::from_millis(600));
    let next = LeaderEpochRecord { epoch: 8, ..record };
    let (_, replaced) = Observation::wait_deadline(Some(same), &next, 1, owner, 300).unwrap();
    assert_eq!(replaced, Instant::now() + Duration::from_millis(500));
    assert!(Observation::wait_deadline(None, &record, 1, record.owner, 300).is_none());
    let vacant = LeaderEpochRecord {
        state: LEADER_STATE_VACANT,
        ..record
    };
    assert!(Observation::wait_deadline(None, &vacant, 1, owner, 300).is_none());
}
