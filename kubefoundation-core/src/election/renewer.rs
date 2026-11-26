use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::renew::classify_renew;
use super::{LeaderFence, Leadership, remaining_lease_or_lost, renew_once};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::Fdb;
use crate::layout::Layout;
use crate::util::wait_stop;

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
        remaining_lease_or_lost(last_ok, self_fence, &leadership.fence)?;

        let deadline = next_renew.min(last_ok + self_fence);
        if Instant::now() < deadline {
            tokio::select! {
                biased;
                _ = wait_stop(&mut stop) => return Ok(()),
                _ = LeaderFence::wait_lost(&mut lost_rx) => return Err(Error::LeadershipLost),
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }

        remaining_lease_or_lost(last_ok, self_fence, &leadership.fence)?;
        let lease_deadline = last_ok + self_fence;
        let attempt_started = Instant::now();
        let renew_res = tokio::select! {
            biased;
            _ = wait_stop(&mut stop) => return Ok(()),
            _ = LeaderFence::wait_lost(&mut lost_rx) => return Err(Error::LeadershipLost),
            res = renew_once(&db, &layout, &leadership, lease_deadline) => res,
        };

        match classify_renew(renew_res, attempt_started, last_ok, self_fence, &leadership)? {
            None => {
                last_ok = attempt_started;
                next_renew = last_ok + renew_interval;
            }
            Some((_, error)) => {
                tracing::warn!("leader heartbeat renew failed: {error}");
                next_renew = Instant::now() + retry_backoff;
            }
        }
    }
}
