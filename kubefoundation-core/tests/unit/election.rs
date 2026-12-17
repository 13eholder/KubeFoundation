// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::LeaderFence;
use crate::util::wait_flag;

#[tokio::test]
async fn test_leader_fence_wait_lost() {
    let fence = LeaderFence::new(1, [7; 16]);
    let mut rx = fence.subscribe();
    let waiter = tokio::spawn(async move {
        wait_flag(&mut rx).await;
    });
    drop(fence);
    waiter.await.unwrap();

    let fence2 = LeaderFence::new(2, [8; 16]);
    let mut rx2 = fence2.subscribe();
    fence2.mark_lost();
    wait_flag(&mut rx2).await;
}
