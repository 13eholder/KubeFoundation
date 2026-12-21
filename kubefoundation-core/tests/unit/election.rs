// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::LeaderFence;
use crate::util::wait_flag;

#[tokio::test]
async fn test_leader_fence_loss_notification() {
    let fence = LeaderFence::new(1, [7; 16]);
    let mut rx = fence.subscribe();
    let mut waiting = std::pin::pin!(wait_flag(&mut rx));
    assert!(futures::poll!(&mut waiting).is_pending());

    fence.mark_lost();

    assert!(futures::poll!(&mut waiting).is_ready());
    assert!(fence.is_lost());
    assert!(futures::poll!(std::pin::pin!(wait_flag(&mut fence.subscribe()))).is_ready());
}

#[tokio::test]
async fn test_leader_fence_drop() {
    let fence = LeaderFence::new(1, [7; 16]);
    let mut rx = fence.subscribe();
    let mut waiting = std::pin::pin!(wait_flag(&mut rx));
    assert!(futures::poll!(&mut waiting).is_pending());

    drop(fence);

    assert!(futures::poll!(&mut waiting).is_ready());
}
