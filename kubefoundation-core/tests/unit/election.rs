use super::LeaderFence;

#[tokio::test]
async fn test_leader_fence_wait_lost() {
    let fence = LeaderFence::new(1, [7; 16]);
    let mut rx = fence.subscribe();
    let waiter = tokio::spawn(async move {
        LeaderFence::wait_lost(&mut rx).await;
    });
    drop(fence);
    waiter.await.unwrap();
}
