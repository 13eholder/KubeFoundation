// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::sync::{oneshot, watch};
use tokio::time::timeout;

use super::TaskGroup;
use crate::{Error, util};

const WAIT: Duration = Duration::from_secs(1);

#[tokio::test(start_paused = true)]
async fn test_backend_drain_keeps_workers_running() {
    let (stop, mut stopped) = watch::channel(false);
    let (drain, mut draining) = watch::channel(false);
    let (ack, received) = oneshot::channel();
    let mut tasks = TaskGroup::new(stop, drain);
    tasks.spawn("publisher", async move {
        util::wait_flag(&mut draining).await;
        ack.send(*stopped.borrow()).unwrap();
        util::wait_flag(&mut stopped).await;
        Ok(())
    });

    tasks.start_drain();
    let stopped_during_drain = timeout(WAIT, received).await.unwrap().unwrap();

    assert!(!stopped_during_drain);
    timeout(WAIT, tasks.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn test_backend_failure_during_drain() {
    let (stop, mut stopped) = watch::channel(false);
    let observer = stopped.clone();
    let (_leader, mut lost) = watch::channel(false);
    let mut tasks = TaskGroup::new(stop, watch::channel(false).0);
    tasks.spawn("worker", async move {
        util::wait_flag(&mut stopped).await;
        Ok(())
    });
    tasks.start_drain();
    tasks.spawn("compactor", async { Err(Error::Timeout) });

    let result = timeout(WAIT, tasks.wait(&mut lost)).await.unwrap();

    assert!(matches!(result, Err(Error::Timeout)));
    assert!(*observer.borrow());
    timeout(WAIT, tasks.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn test_backend_loss_preserves_task_error() {
    let mut tasks = TaskGroup::new(watch::channel(false).0, watch::channel(false).0);
    let (leader, mut lost) = watch::channel(false);
    tasks.spawn("renewer", async move {
        leader.send_replace(true);
        Err(Error::Timeout)
    });

    let result = timeout(WAIT, tasks.wait(&mut lost)).await.unwrap();
    let shutdown = timeout(WAIT, tasks.shutdown()).await.unwrap();

    assert!(matches!(
        (result, shutdown),
        (Err(Error::Timeout), Ok(())) | (Err(Error::LeadershipLost), Err(Error::Timeout))
    ));
}
