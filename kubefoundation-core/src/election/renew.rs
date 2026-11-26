use std::time::Duration;

use tokio::time::Instant;

use super::{Leadership, remaining_lease, remaining_lease_or_lost};
use crate::Error;
use crate::fdb::{Fdb, SINGLE_OP_TIMEOUT, Tx, TxBudget, WritePolicy, WriteStep};
use crate::layout::{Layout, LeaderHeartbeatRecord, Meta};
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

pub(crate) async fn renew_once(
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
    Ok(WriteStep::Commit(()))
}
