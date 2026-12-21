// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Stateless cross-module helpers for cursor keys, non-cryptographic hashing, wall time, and shutdown.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;

pub(crate) const BG_RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// Returns the smallest byte string strictly greater than `key` by appending `0x00`.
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

/// Returns the current Unix timestamp in milliseconds.
///
/// # Panics
/// Panics if the system clock precedes `UNIX_EPOCH` or overflows `i64`.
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

/// Runs `fut` until completion or until `stop` becomes `true`, returning `Ok(())` on shutdown.
///
/// Biased toward `stop` so an already-signaled shutdown exits without polling `fut`.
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
