use std::time::Duration;

use tokio::time::Instant;

use super::{Leadership, is_transient, remaining_lease, retry_commit, retry_write};
use crate::Error;
use crate::fdb::{Fdb, Tx};
use crate::layout::{LEADER_STATE_ACTIVE, Layout, LeaderEpochRecord, LeaderHeartbeatRecord, Meta};
use crate::metrics::{RenewOutcome, TxOp, record_leader_renew};

pub(crate) async fn confirm_leader(
    db: &Fdb,
    layout: &Layout,
    leadership: &Leadership,
    self_fence: Duration,
) -> Result<Instant, Error> {
    loop {
        let Some(remaining) = remaining_lease(leadership.lease_anchor, self_fence) else {
            leadership.mark_lost();
            return Err(Error::LeadershipLost);
        };

        let attempt_started = Instant::now();
        match tokio::time::timeout(remaining, renew_once(db, layout, leadership)).await {
            Ok(Ok(())) => {
                let Some(rem) = remaining_lease(attempt_started, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Ok, rem);
                return Ok(attempt_started);
            }
            Ok(Err(Error::LeadershipLost)) | Err(_) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(leadership.lease_anchor, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(Error::LeadershipLost);
            }
            Ok(Err(error)) if is_transient(&error) => {
                tracing::warn!("leader startup renew failed, retrying: {error}");
                let Some(rem) = remaining_lease(leadership.lease_anchor, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Transient, rem);
                tokio::time::sleep(Duration::from_millis(50).min(rem)).await;
            }
            Ok(Err(error)) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(leadership.lease_anchor, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(error);
            }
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
    let max_attempts = db.max_attempts();
    let mut tx = db.tx(TxOp::ElectionRenew)?;

    for attempt in 1..=max_attempts {
        if let Err(error) = prepare_renew(&tx, &epoch_key, &hb_key, leadership).await {
            tx = retry_write(tx, error, attempt, max_attempts).await?;
            continue;
        }

        match tx.commit().await {
            Ok(_) => return Ok(()),
            Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
        }
    }
    Err(Error::Timeout)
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
    if epoch_rec.state != LEADER_STATE_ACTIVE
        || epoch_rec.epoch != leadership.epoch
        || epoch_rec.owner != leadership.owner
    {
        return Err(Error::LeadershipLost);
    }

    let cur_seq = hb_raw
        .as_deref()
        .map(LeaderHeartbeatRecord::decode)
        .transpose()?
        .filter(|hb| hb.epoch == leadership.epoch)
        .map_or(0, |hb| hb.seq);

    tx.set(
        hb_key,
        &LeaderHeartbeatRecord {
            epoch: leadership.epoch,
            seq: cur_seq + 1,
        }
        .encode(),
    );
    Ok(())
}
