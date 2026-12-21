// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Stateless-table lease scheduler backed by FDB `SUB_LEASE` expiry indexes.

mod reaper;

use std::sync::Arc;

pub(crate) use reaper::run_reaper;
use tokio::sync::Notify;

use crate::Error;
use crate::metrics::{ReapOutcome, record_lessor_reap};
use crate::mvcc::{ExpiredLease, Mvcc, RevokeStep};
use crate::util::now_ms;

const REVOKE_BATCH: usize = 1000;
const REVOKE_PAGE_BYTES: usize = 1024 * 1024;
const MIN_LEASE_TTL_SECS: i64 = 5;
const MAX_LEASE_TTL_SECS: i64 = 9_000_000_000;

pub(crate) struct Lessor {
    mvcc: Arc<Mvcc>,
    wake: Notify,
}

impl Lessor {
    pub(crate) fn new(mvcc: Arc<Mvcc>) -> Self {
        Self {
            mvcc,
            wake: Notify::new(),
        }
    }

    /// Grants a lease with an auto-assigned versionstamp ID and wakes the background reaper.
    ///
    /// Clamps `ttl < 5` up to `5s`; rejects `ttl > 9_000_000_000s` or millisecond overflow with
    /// [`Error::LeaseTtlTooLarge`].
    pub(crate) async fn grant(&self, ttl: i64) -> Result<(i64, i64), Error> {
        if ttl > MAX_LEASE_TTL_SECS {
            return Err(Error::LeaseTtlTooLarge);
        }
        let ttl = ttl.max(MIN_LEASE_TTL_SECS);
        let ttl_ms = ttl.checked_mul(1000).ok_or(Error::LeaseTtlTooLarge)?;
        let expire_at_ms = now_ms()
            .checked_add(ttl_ms)
            .ok_or(Error::LeaseTtlTooLarge)?;
        let id = self.mvcc.put_lease(expire_at_ms).await?;
        self.wake.notify_one();
        Ok((id, ttl))
    }

    async fn revoke(&self, lease: ExpiredLease) -> Result<(), Error> {
        loop {
            match self
                .mvcc
                .revoke_lease_step(lease, REVOKE_BATCH, REVOKE_PAGE_BYTES)
                .await
            {
                Ok(RevokeStep::Continue) => {}
                Ok(RevokeStep::Done) => {
                    record_lessor_reap(ReapOutcome::Ok);
                    return Ok(());
                }
                Err(err) => {
                    record_lessor_reap(ReapOutcome::Error);
                    return Err(err);
                }
            }
        }
    }
}
