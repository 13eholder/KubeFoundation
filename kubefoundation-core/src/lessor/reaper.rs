use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use super::Lessor;
use crate::Error;
use crate::mvcc::ExpiredLeases;
use crate::util::{BG_RETRY_BACKOFF, now_ms, run_until_stop, sleep_or_stop};

const EXPIRED_SCAN_BATCH: usize = 64;

pub(crate) async fn run_reaper(
    lessor: Arc<Lessor>,
    stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    run_until_stop(stop.clone(), reap_loop(&lessor, stop)).await
}

async fn reap_loop(lessor: &Lessor, mut stop: watch::Receiver<bool>) -> Result<(), Error> {
    loop {
        let notified = lessor.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let scan = match lessor
            .mvcc
            .find_expired_leases(now_ms(), EXPIRED_SCAN_BATCH)
            .await
        {
            Ok(scan) => scan,
            Err(err) if err.is_transient() => {
                tracing::warn!("lease reaper scan failed, retrying: {err}");
                if sleep_or_stop(BG_RETRY_BACKOFF, &mut stop).await {
                    return Ok(());
                }
                continue;
            }
            Err(err) => return Err(err),
        };

        match scan {
            ExpiredLeases::Expired(expired) => {
                for lease in expired {
                    match lessor.revoke(lease).await {
                        Ok(()) => {}
                        Err(err) if err.is_transient() => {
                            tracing::warn!("lease reaper revoke failed, retrying: {err}");
                            if sleep_or_stop(BG_RETRY_BACKOFF, &mut stop).await {
                                return Ok(());
                            }
                            break;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            ExpiredLeases::NextExpiry(next_expiry_ms) => {
                let wait = match next_expiry_ms {
                    Some(deadline) => {
                        let delay_ms = deadline.saturating_sub(now_ms()) as u64;
                        Duration::from_millis(delay_ms).min(lessor.scan_interval())
                    }
                    None => lessor.scan_interval(),
                };
                if wait.is_zero() {
                    continue;
                }
                tokio::select! {
                    _ = &mut notified => {}
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        }
    }
}
