use std::time::Duration;

use tokio::time::Instant;

use super::{Leadership, is_transient, remaining_lease, remaining_lease_or_lost};
use crate::Error;
use crate::fdb::{
    Fdb, SINGLE_OP_TIMEOUT, StepOutcome, Tx, TxBudget, WritePolicy, WriteStep, run_at,
};
use crate::layout::{Layout, LeaderEpochRecord, LeaderHeartbeatRecord, Meta};
use crate::metrics::{RenewOutcome, TxOp, record_leader_renew};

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
                tokio::time::sleep(Duration::from_millis(50).min(rem)).await;
            }
        }
    }
}

pub(super) fn classify_renew(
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
        Err(error) if is_transient(&error) => {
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

pub(crate) async fn renew_once(
    db: &Fdb,
    layout: &Layout,
    leadership: &Leadership,
    lease_deadline: Instant,
) -> Result<(), Error> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let deadline = (Instant::now() + SINGLE_OP_TIMEOUT).min(lease_deadline);
    let mut w = db.write_tx(TxOp::ElectionRenew, TxBudget::Deadline(deadline))?;
    loop {
        let res = run_at(
            w.deadline(),
            prepare_renew(w.tx(), &epoch_key, &hb_key, leadership),
        )
        .await
        .map(WriteStep::Commit);
        match w.step(WritePolicy::ReplaySafe, false, res, |_| {}).await? {
            StepOutcome::Retry => {}
            StepOutcome::Done(()) | StepOutcome::Committed { value: (), .. } => return Ok(()),
            StepOutcome::CommitUnknown => {
                w.timeout();
                return Err(Error::Timeout);
            }
        }
    }
}

async fn prepare_renew(
    tx: &Tx,
    epoch_key: &[u8],
    hb_key: &[u8],
    leadership: &Leadership,
) -> Result<(), Error> {
    let (epoch_raw, hb_raw) = futures::try_join!(tx.get(epoch_key, false), tx.get(hb_key, false))?;
    let Some(epoch_raw) = epoch_raw else {
        return Err(Error::LeadershipLost);
    };
    let epoch_rec = LeaderEpochRecord::decode(&epoch_raw, Meta::LeaderEpoch.name().as_bytes())?;
    if !leadership.fence.matches(&epoch_rec) {
        return Err(Error::LeadershipLost);
    }

    let epoch = leadership.fence.epoch();
    let cur_seq = hb_raw
        .as_deref()
        .map(|raw| LeaderHeartbeatRecord::decode(raw, Meta::LeaderHeartbeat.name().as_bytes()))
        .transpose()?
        .filter(|hb| hb.epoch == epoch)
        .map_or(0, |hb| hb.seq);

    tx.set(
        hb_key,
        &LeaderHeartbeatRecord {
            epoch,
            seq: cur_seq + 1,
        }
        .encode(),
    );
    Ok(())
}
