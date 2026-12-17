// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;

pub(crate) const BG_RETRY_BACKOFF: Duration = Duration::from_millis(100);

pub(crate) fn continue_key(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next
}

pub(crate) fn fnv1a32(data: &[u8]) -> u32 {
    let mut hash: u32 = 0x811C_9DC5;
    for &b in data {
        hash ^= u32::from(b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock precedes Unix epoch")
        .as_millis()
        .try_into()
        .expect("Unix milliseconds fit i64")
}

pub(crate) async fn wait_flag(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|&v| v).await;
}

pub(crate) async fn run_until_stop<E>(
    mut stop: watch::Receiver<bool>,
    fut: impl Future<Output = Result<(), E>>,
) -> Result<(), E> {
    if *stop.borrow() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = wait_flag(&mut stop) => Ok(()),
        result = fut => result,
    }
}

pub(crate) async fn sleep_or_stop(duration: Duration, stop: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        biased;
        _ = wait_flag(stop) => true,
        _ = tokio::time::sleep(duration) => false,
    }
}
