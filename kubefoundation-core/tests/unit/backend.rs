// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use tokio::sync::watch;

use super::TaskGroup;
use crate::{Error, util};

#[tokio::test]
async fn test_backend_failure_during_drain() {
    let (stop, mut stopped) = watch::channel(false);
    let (drain, draining) = watch::channel(false);
    let (_leader, mut lost) = watch::channel(false);
    let mut tasks = TaskGroup::new(stop, drain);
    tasks.spawn("worker", async move {
        util::wait_flag(&mut stopped).await;
        Ok(())
    });
    tasks.start_drain();
    assert!(*draining.borrow());
    assert!(!*tasks.stop.borrow());
    tasks.spawn("compactor", async { Err(Error::Timeout) });
    assert!(matches!(tasks.wait(&mut lost).await, Err(Error::Timeout)));
    assert!(*tasks.stop.borrow());
    tasks.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_backend_loss_preserves_task_error() {
    let mut tasks = TaskGroup::new(watch::channel(false).0, watch::channel(false).0);
    let (leader, mut lost) = watch::channel(false);
    tasks.spawn("renewer", async move {
        leader.send_replace(true);
        Err(Error::Timeout)
    });
    let result = tasks.wait(&mut lost).await;
    let shutdown = tasks.shutdown().await;
    assert!(matches!(
        (result, shutdown),
        (Err(Error::Timeout), Ok(())) | (Err(Error::LeadershipLost), Err(Error::Timeout))
    ));
}
