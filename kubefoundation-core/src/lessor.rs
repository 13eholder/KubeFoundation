mod reaper;

use std::sync::Arc;
use std::time::Duration;

pub(crate) use reaper::run_reaper;
use tokio::sync::Notify;

use crate::Error;
use crate::config::LeaseConfig;
use crate::layout::LEASE_REVOKING_EXPIRY_MS;
use crate::metrics::{ReapOutcome, record_lessor_reap};
use crate::mvcc::{ExpiredLease, Mvcc, RevokeStep};
use crate::util::now_ms;

const MIN_LEASE_TTL_SECS: i64 = 5;
const MAX_LEASE_TTL_SECS: i64 = 9_000_000_000;

pub(crate) struct Lessor {
    mvcc: Arc<Mvcc>,
    wake: Notify,
    config: LeaseConfig,
}

impl Lessor {
    pub(crate) fn new(mvcc: Arc<Mvcc>, config: LeaseConfig) -> Arc<Self> {
        Arc::new(Self {
            mvcc,
            wake: Notify::new(),
            config,
        })
    }

    pub(crate) async fn grant(&self, ttl: i64) -> Result<(i64, i64), Error> {
        if ttl > MAX_LEASE_TTL_SECS {
            return Err(Error::LeaseTtlTooLarge);
        }
        let ttl = ttl.max(MIN_LEASE_TTL_SECS);
        let ttl_ms = ttl.checked_mul(1000).ok_or(Error::LeaseTtlTooLarge)?;
        let expire_at_ms = now_ms()
            .checked_add(ttl_ms)
            .ok_or(Error::LeaseTtlTooLarge)?;
        let id = self.mvcc.put_lease(ttl, expire_at_ms).await?;
        self.wake.notify_one();
        Ok((id, ttl))
    }

    async fn revoke(&self, lease: ExpiredLease) -> Result<(), Error> {
        let mut expiry_ms = lease.expiry_ms;
        loop {
            match self
                .mvcc
                .revoke_lease_step(
                    lease.id,
                    expiry_ms,
                    self.config.revoke_batch,
                    self.config.revoke_page_bytes,
                )
                .await
            {
                Ok(RevokeStep::Continue) => {
                    expiry_ms = LEASE_REVOKING_EXPIRY_MS;
                }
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

    fn scan_interval(&self) -> Duration {
        Duration::from_millis(self.config.scan_interval_ms)
    }
}
