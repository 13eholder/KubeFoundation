// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::{Leadership, heartbeat_seq, remaining_lease, remaining_lease_or_lost};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, SINGLE_OP_TIMEOUT, Tx, TxBudget, TxOp, WritePolicy, WriteStep};
use crate::layout::{Layout, LeaderHeartbeatRecord, Meta};
use crate::metrics::{RenewOutcome, record_leader_renew};
use crate::util::{BG_RETRY_BACKOFF, run_until_stop, wait_flag};

pub(crate) async fn confirm_leader(
    db: &Fdb,
    layout: &Layout,
    leadership: &Leadership,
    self_fence: Duration,
) -> Result<Instant, Error> {
    let lease_deadline = leadership.lease_anchor + self_fence;
    loop {
        leadership.remaining_or_lost(self_fence)?;
        let attempt_started = Instant::now();
        let res = renew_once(db, layout, leadership, lease_deadline).await;
        match classify_renew(
            res,
            attempt_started,
            leadership.lease_anchor,
            self_fence,
            leadership,
        )? {
            None => return Ok(attempt_started),
            Some((rem, error)) => {
                tracing::warn!("leader startup renew failed, retrying: {error}");
                tokio::time::sleep(BG_RETRY_BACKOFF.min(rem)).await;
            }
        }
    }
}

pub(crate) async fn run(
    db: Fdb,
    layout: Layout,
    leadership: Leadership,
    cfg: ElectionConfig,
    stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    run_until_stop(stop, renew_loop(db, layout, leadership, cfg)).await
}

async fn renew_loop(
    db: Fdb,
    layout: Layout,
    leadership: Leadership,
    cfg: ElectionConfig,
) -> Result<(), Error> {
    let mut last_ok = leadership.lease_anchor;
    let renew_interval = Duration::from_millis(cfg.renew_interval_ms);
    let self_fence = Duration::from_millis(cfg.self_fence_ms);
    let retry_backoff = BG_RETRY_BACKOFF.min(renew_interval);
    let mut next_renew = last_ok + renew_interval;
    let mut lost_rx = leadership.fence.subscribe();

    loop {
        if *lost_rx.borrow() {
            return Err(Error::LeadershipLost);
        }
        remaining_lease_or_lost(last_ok, self_fence, &leadership.fence)?;

        let deadline = next_renew.min(last_ok + self_fence);
        if Instant::now() < deadline {
            tokio::select! {
                biased;
                _ = wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }

        remaining_lease_or_lost(last_ok, self_fence, &leadership.fence)?;
        let lease_deadline = last_ok + self_fence;
        let attempt_started = Instant::now();
        let renew_res = tokio::select! {
            biased;
            _ = wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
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

fn classify_renew(
    result: Result<(), Error>,
    attempt_started: Instant,
    anchor: Instant,
    self_fence: Duration,
    leadership: &Leadership,
) -> Result<Option<(Duration, Error)>, Error> {
    match result {
        Ok(()) => match remaining_lease_or_lost(attempt_started, self_fence, &leadership.fence) {
            Ok(rem) => {
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Ok, rem);
                Ok(None)
            }
            Err(err) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    Duration::ZERO,
                );
                Err(err)
            }
        },
        Err(Error::LeadershipLost) => {
            record_leader_renew(
                attempt_started.elapsed(),
                RenewOutcome::Lost,
                remaining_lease(anchor, self_fence).unwrap_or(Duration::ZERO),
            );
            leadership.fence.mark_lost();
            Err(Error::LeadershipLost)
        }
        Err(error) if error.is_transient() => {
            match remaining_lease_or_lost(anchor, self_fence, &leadership.fence) {
                Ok(rem) => {
                    record_leader_renew(attempt_started.elapsed(), RenewOutcome::Transient, rem);
                    Ok(Some((rem, error)))
                }
                Err(err) => {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    Err(err)
                }
            }
        }
        Err(error) => {
            record_leader_renew(
                attempt_started.elapsed(),
                RenewOutcome::Lost,
                remaining_lease(anchor, self_fence).unwrap_or(Duration::ZERO),
            );
            leadership.fence.mark_lost();
            Err(error)
        }
    }
}

async fn renew_once(
    db: &Fdb,
    layout: &Layout,
    leadership: &Leadership,
    lease_deadline: Instant,
) -> Result<(), Error> {
    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let deadline = (Instant::now() + SINGLE_OP_TIMEOUT).min(lease_deadline);
    db.write(
        TxOp::ElectionRenew,
        WritePolicy::ReplaySafe,
        TxBudget::Deadline(deadline),
        &(layout, hb_key.as_slice(), leadership),
        |tx, &(layout, hb_key, leadership)| Box::pin(prepare_renew(tx, layout, hb_key, leadership)),
    )
    .await?;
    Ok(())
}

async fn prepare_renew(
    tx: &Tx,
    layout: &Layout,
    hb_key: &[u8],
    leadership: &Leadership,
) -> Result<WriteStep<()>, Error> {
    let ((), hb_raw) = futures::try_join!(leadership.fence.check(tx, layout), async {
        tx.get(hb_key, false).await.map_err(Error::from)
    })?;

    let epoch = leadership.fence.epoch();
    let hb_rec = hb_raw
        .as_deref()
        .map(|raw| LeaderHeartbeatRecord::decode(raw, Meta::LeaderHeartbeat.name().as_bytes()))
        .transpose()?;
    let cur_seq = heartbeat_seq(hb_rec.as_ref(), epoch);

    tx.set(
        hb_key,
        &LeaderHeartbeatRecord {
            epoch,
            seq: cur_seq + 1,
        }
        .encode(),
    );
    Ok(WriteStep::Commit(()))
}
