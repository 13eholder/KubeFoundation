use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::observe::{ObserveOutcome, observe_and_watch};
use super::{LeaderFence, Leadership};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, Tx, TxBudget, WritePolicy, WriteStep};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord,
    Meta,
};
use crate::metrics::{LeaderTransition, TxOp, record_leader_state, record_leader_transition};
use crate::util::{sleep_or_stop, wait_stop};

pub(crate) async fn campaign_until_leader(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<Option<Leadership>, Error> {
    let mut owner = [0u8; 16];
    getrandom::fill(&mut owner).map_err(|e| Error::Internal(format!("getrandom failed: {e}")))?;

    let mut observed: Option<(u64, u64)> = None;
    let mut last_progress = Instant::now();
    record_leader_state(false, 0);

    loop {
        if *stop.borrow() {
            return Ok(None);
        }

        let observe_result = {
            let mut stop_obs = stop.clone();
            tokio::select! {
                biased;
                _ = wait_stop(&mut stop_obs) => return Ok(None),
                res = observe_and_watch(db, layout, cfg, owner, &mut observed, &mut last_progress) => res,
            }
        };

        let outcome = match observe_result {
            Ok(outcome) => outcome,
            Err(error) if error.is_transient() => {
                tracing::warn!("election observe failed, retrying: {error}");
                if sleep_or_stop(Duration::from_millis(250), &mut stop).await {
                    return Ok(None);
                }
                continue;
            }
            Err(error) => return Err(error),
        };

        match outcome {
            ObserveOutcome::Wait {
                w_epoch,
                w_hb,
                deadline,
            } => {
                let watch_err = tokio::select! {
                    biased;
                    _ = wait_stop(&mut stop) => return Ok(None),
                    res = w_epoch => res.is_err(),
                    res = w_hb => res.is_err(),
                    _ = tokio::time::sleep_until(deadline) => false,
                };
                if watch_err && sleep_or_stop(Duration::from_millis(50), &mut stop).await {
                    return Ok(None);
                }
            }
            ObserveOutcome::Campaign {
                prev_epoch,
                prev_seq,
            } => {
                let campaign_result = {
                    let mut stop_camp = stop.clone();
                    tokio::select! {
                        biased;
                        _ = wait_stop(&mut stop_camp) => return Ok(None),
                        res = try_campaign(db, layout, cfg, owner, prev_epoch, prev_seq) => res,
                    }
                };
                match campaign_result {
                    Ok(Some(leadership)) => {
                        record_leader_state(true, leadership.fence.epoch());
                        record_leader_transition(LeaderTransition::Acquired);
                        return Ok(Some(leadership));
                    }
                    Ok(None) => {
                        observed = None;
                        let jitter = Duration::from_millis(5 + u64::from(owner[0] % 32));
                        if sleep_or_stop(jitter, &mut stop).await {
                            return Ok(None);
                        }
                    }
                    Err(error) if error.is_transient() => {
                        tracing::warn!("election campaign failed, retrying: {error}");
                        observed = None;
                        if sleep_or_stop(Duration::from_millis(250), &mut stop).await {
                            return Ok(None);
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
    }
}

pub(crate) async fn try_campaign(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
    owner: [u8; 16],
    prev_epoch: u64,
    prev_seq: u64,
) -> Result<Option<Leadership>, Error> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let first_attempt = Instant::now();
    let res = db
        .write(
            TxOp::ElectionCampaign,
            WritePolicy::ReplaySafe,
            TxBudget::SinglePoint,
            &(
                epoch_key.as_slice(),
                hb_key.as_slice(),
                cfg,
                owner,
                prev_epoch,
                prev_seq,
            ),
            |tx, &(epoch_key, hb_key, cfg, owner, prev_epoch, prev_seq)| {
                Box::pin(prepare_campaign(
                    tx, epoch_key, hb_key, cfg, owner, prev_epoch, prev_seq,
                ))
            },
        )
        .await?;
    Ok(res.value.map(|target_epoch| Leadership {
        fence: Arc::new(LeaderFence::new(target_epoch, owner)),
        lease_anchor: first_attempt,
    }))
}

async fn prepare_campaign(
    tx: &Tx,
    epoch_key: &[u8],
    hb_key: &[u8],
    cfg: ElectionConfig,
    owner: [u8; 16],
    prev_epoch: u64,
    prev_seq: u64,
) -> Result<WriteStep<Option<u64>>, Error> {
    let (epoch_raw, hb_raw) = futures::try_join!(tx.get(epoch_key, false), tx.get(hb_key, false))?;

    let epoch_rec = epoch_raw
        .as_deref()
        .map(|raw| LeaderEpochRecord::decode(raw, Meta::LeaderEpoch.name().as_bytes()))
        .transpose()?;
    let hb_rec = hb_raw
        .as_deref()
        .map(|raw| LeaderHeartbeatRecord::decode(raw, Meta::LeaderHeartbeat.name().as_bytes()))
        .transpose()?;

    let target_epoch = prev_epoch + 1;
    if let Some(rec) = &epoch_rec
        && rec.epoch == target_epoch
        && rec.owner == owner
        && rec.state == LEADER_STATE_ACTIVE
    {
        return Ok(WriteStep::Done(Some(target_epoch)));
    }

    let matched = match (prev_epoch, epoch_rec) {
        (0, None) => true,
        (expected, Some(rec)) if rec.epoch == expected => {
            rec.state == LEADER_STATE_VACANT
                || (rec.state == LEADER_STATE_ACTIVE
                    && hb_rec
                        .filter(|hb| hb.epoch == expected)
                        .map_or(0, |hb| hb.seq)
                        == prev_seq)
        }
        _ => false,
    };
    if !matched {
        return Ok(WriteStep::Done(None));
    }

    let new_epoch = LeaderEpochRecord {
        epoch: target_epoch,
        owner,
        lease_ms: cfg.lease_ms,
        state: LEADER_STATE_ACTIVE,
    };
    let new_hb = LeaderHeartbeatRecord {
        epoch: target_epoch,
        seq: 1,
    };

    tx.set(epoch_key, &new_epoch.encode());
    tx.set(hb_key, &new_hb.encode());

    Ok(WriteStep::Commit(Some(target_epoch)))
}
