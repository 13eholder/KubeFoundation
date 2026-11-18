use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::{Leadership, is_transient, remaining_lease, renew_once};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::Fdb;
use crate::layout::Layout;
use crate::metrics::{RenewOutcome, record_leader_renew};
use crate::util::wait_flag;

pub(crate) async fn run(
    db: Fdb,
    layout: Layout,
    leadership: Leadership,
    cfg: ElectionConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    let mut last_ok = leadership.lease_anchor;
    let renew_interval = Duration::from_millis(cfg.renew_interval_ms);
    let self_fence = Duration::from_millis(cfg.self_fence_ms);
    let retry_backoff = Duration::from_millis(100).min(renew_interval);
    let mut next_renew = last_ok + renew_interval;
    let mut lost_rx = leadership.fence.subscribe();

    loop {
        if *stop.borrow() {
            return Ok(());
        }
        if *lost_rx.borrow() {
            return Err(Error::LeadershipLost);
        }
        if remaining_lease(last_ok, self_fence).is_none() {
            leadership.fence.mark_lost();
            return Err(Error::LeadershipLost);
        }

        let deadline = next_renew.min(last_ok + self_fence);
        if Instant::now() < deadline {
            tokio::select! {
                biased;
                _ = wait_flag(&mut stop) => return Ok(()),
                _ = wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }

        let Some(remaining) = remaining_lease(last_ok, self_fence) else {
            leadership.fence.mark_lost();
            return Err(Error::LeadershipLost);
        };

        let attempt_started = Instant::now();
        let renew_res = tokio::select! {
            biased;
            _ = wait_flag(&mut stop) => return Ok(()),
            _ = wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
            res = tokio::time::timeout(remaining, renew_once(&db, &layout, &leadership)) => res,
        };

        match renew_res {
            Ok(Ok(())) => {
                last_ok = attempt_started;
                next_renew = last_ok + renew_interval;
                let Some(rem) = remaining_lease(last_ok, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.fence.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Ok, rem);
            }
            Ok(Err(Error::LeadershipLost)) | Err(_) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(last_ok, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.fence.mark_lost();
                return Err(Error::LeadershipLost);
            }
            Ok(Err(error)) if is_transient(&error) => {
                tracing::warn!("leader heartbeat renew failed: {error}");
                let Some(rem) = remaining_lease(last_ok, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.fence.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Transient, rem);
                next_renew = Instant::now() + retry_backoff;
            }
            Ok(Err(error)) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(last_ok, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.fence.mark_lost();
                return Err(error);
            }
        }
    }
}
