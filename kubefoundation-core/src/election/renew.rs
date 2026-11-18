use std::time::Duration;

use tokio::time::Instant;

use super::{Leadership, is_transient, remaining_lease, remaining_lease_or_lost};
use crate::Error;
use crate::fdb::{Fdb, Tx, WriteStep};
use crate::layout::{Layout, LeaderEpochRecord, LeaderHeartbeatRecord, Meta};
use crate::metrics::{RenewOutcome, TxOp, record_leader_renew};

pub(crate) async fn confirm_leader(
    db: &Fdb,
    layout: &Layout,
    leadership: &Leadership,
    self_fence: Duration,
) -> Result<Instant, Error> {
    loop {
        let remaining = leadership.remaining_or_lost(self_fence)?;
        let attempt_started = Instant::now();
        let res = tokio::time::timeout(remaining, renew_once(db, layout, leadership)).await;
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
    result: Result<Result<(), Error>, tokio::time::error::Elapsed>,
    attempt_started: Instant,
    anchor: Instant,
    self_fence: Duration,
    leadership: &Leadership,
) -> Result<Option<(Duration, Error)>, Error> {
    match result {
        Ok(Ok(())) => match remaining_lease_or_lost(attempt_started, self_fence, &leadership.fence)
        {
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
        Ok(Err(Error::LeadershipLost)) | Err(_) => {
            record_leader_renew(
                attempt_started.elapsed(),
                RenewOutcome::Lost,
                remaining_lease(anchor, self_fence).unwrap_or(Duration::ZERO),
            );
            leadership.fence.mark_lost();
            Err(Error::LeadershipLost)
        }
        Ok(Err(error)) if is_transient(&error) => {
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
        Ok(Err(error)) => {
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
) -> Result<(), Error> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let mut w = db.write_tx(TxOp::ElectionRenew)?;
    loop {
        let res = prepare_renew(w.tx(), &epoch_key, &hb_key, leadership)
            .await
            .map(WriteStep::Commit);
        if let Some(()) = w.step(res).await? {
            return Ok(());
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
    let epoch_rec = LeaderEpochRecord::decode(&epoch_raw)?;
    if !leadership.fence.matches(&epoch_rec) {
        return Err(Error::LeadershipLost);
    }

    let epoch = leadership.fence.epoch();
    let cur_seq = hb_raw
        .as_deref()
        .map(LeaderHeartbeatRecord::decode)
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
