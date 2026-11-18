use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::Error;
use crate::config::ElectionConfig;
use crate::election::{self, Leadership};
use crate::fdb::Fdb;
use crate::layout::Layout;
use crate::metrics::{RenewOutcome, record_leader_renew};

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
    let mut lost_rx = leadership.lost.subscribe();

    loop {
        if *stop.borrow() {
            return Ok(());
        }
        if *lost_rx.borrow() {
            return Err(Error::LeadershipLost);
        }
        if election::remaining_lease(last_ok, self_fence).is_none() {
            leadership.mark_lost();
            return Err(Error::LeadershipLost);
        }

        let deadline = next_renew.min(last_ok + self_fence);
        if Instant::now() < deadline {
            tokio::select! {
                biased;
                _ = election::wait_flag(&mut stop) => return Ok(()),
                _ = election::wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }

        let Some(remaining) = election::remaining_lease(last_ok, self_fence) else {
            leadership.mark_lost();
            return Err(Error::LeadershipLost);
        };

        let attempt_started = Instant::now();
        let renew_res = tokio::select! {
            biased;
            _ = election::wait_flag(&mut stop) => return Ok(()),
            _ = election::wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
            res = tokio::time::timeout(remaining, election::renew_once(&db, &layout, &leadership)) => res,
        };

        match renew_res {
            Ok(Ok(())) => {
                last_ok = attempt_started;
                next_renew = last_ok + renew_interval;
                let Some(rem) = election::remaining_lease(last_ok, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Ok, rem);
            }
            Ok(Err(Error::LeadershipLost)) | Err(_) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    election::remaining_lease(last_ok, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(Error::LeadershipLost);
            }
            Ok(Err(error)) if election::is_transient(&error) => {
                tracing::warn!("leader heartbeat renew failed: {error}");
                let Some(rem) = election::remaining_lease(last_ok, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Transient, rem);
                next_renew = Instant::now() + retry_backoff;
            }
            Ok(Err(error)) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    election::remaining_lease(last_ok, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(error);
            }
        }
    }
}
