// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::observe::{ObserveOutcome, observe_and_watch};
use super::{LeaderFence, Leadership, heartbeat_seq, read_election_state};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, Tx, TxBudget, TxOp, WritePolicy, WriteStep};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord,
    Meta,
};
use crate::metrics::{LeaderTransition, record_leader_state, record_leader_transition};
use crate::util::{BG_RETRY_BACKOFF, fnv1a32, sleep_or_stop, wait_flag};

const WATCH_ERROR_BACKOFF: Duration = Duration::from_millis(50);

struct CampaignArgs<'a> {
    epoch_key: &'a [u8],
    hb_key: &'a [u8],
    cfg: ElectionConfig,
    owner: [u8; 16],
    prev_epoch: u64,
    prev_seq: u64,
}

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
    let mut attempt: u32 = 0;
    record_leader_state(false, 0);

    loop {
        if *stop.borrow() {
            return Ok(None);
        }

        let observe_result = {
            let mut stop_obs = stop.clone();
            tokio::select! {
                biased;
                _ = wait_flag(&mut stop_obs) => return Ok(None),
                res = observe_and_watch(db, layout, cfg, owner, &mut observed, &mut last_progress) => res,
            }
        };

        let outcome = match observe_result {
            Ok(outcome) => outcome,
            Err(error) if error.is_transient() => {
                tracing::warn!("election observe failed, retrying: {error}");
                if sleep_or_stop(BG_RETRY_BACKOFF, &mut stop).await {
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
                    _ = wait_flag(&mut stop) => return Ok(None),
                    res = w_epoch => res.is_err(),
                    res = w_hb => res.is_err(),
                    _ = tokio::time::sleep_until(deadline) => false,
                };
                if watch_err && sleep_or_stop(WATCH_ERROR_BACKOFF, &mut stop).await {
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
                        _ = wait_flag(&mut stop_camp) => return Ok(None),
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
                        let mut seed = [0u8; 28];
                        seed[..16].copy_from_slice(&owner);
                        seed[16..24].copy_from_slice(&prev_epoch.to_le_bytes());
                        seed[24..].copy_from_slice(&attempt.to_le_bytes());
                        attempt = attempt.wrapping_add(1);
                        let jitter = Duration::from_millis(5 + u64::from(fnv1a32(&seed) % 32));
                        if sleep_or_stop(jitter, &mut stop).await {
                            return Ok(None);
                        }
                    }
                    Err(error) if error.is_transient() => {
                        tracing::warn!("election campaign failed, retrying: {error}");
                        observed = None;
                        if sleep_or_stop(BG_RETRY_BACKOFF, &mut stop).await {
                            return Ok(None);
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }
    }
}

async fn try_campaign(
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
    let args = CampaignArgs {
        epoch_key: epoch_key.as_slice(),
        hb_key: hb_key.as_slice(),
        cfg,
        owner,
        prev_epoch,
        prev_seq,
    };
    let target_epoch = db
        .write(
            TxOp::ElectionCampaign,
            WritePolicy::ReplaySafe,
            TxBudget::Op,
            &args,
            |tx, args| Box::pin(prepare_campaign(tx, args)),
        )
        .await?;
    Ok(target_epoch.map(|target_epoch| Leadership {
        fence: Arc::new(LeaderFence::new(target_epoch, owner)),
        lease_anchor: first_attempt,
    }))
}

async fn prepare_campaign(
    tx: &Tx,
    args: &CampaignArgs<'_>,
) -> Result<WriteStep<Option<u64>>, Error> {
    let (epoch_rec, hb_rec) = read_election_state(tx, args.epoch_key, args.hb_key).await?;

    let target_epoch = args.prev_epoch + 1;
    if let Some(rec) = &epoch_rec
        && rec.epoch == target_epoch
        && rec.owner == args.owner
        && rec.state == LEADER_STATE_ACTIVE
    {
        return Ok(WriteStep::Done(Some(target_epoch)));
    }

    let matched = match (args.prev_epoch, epoch_rec) {
        (0, None) => true,
        (expected, Some(rec)) if rec.epoch == expected => {
            rec.state == LEADER_STATE_VACANT
                || (rec.state == LEADER_STATE_ACTIVE
                    && heartbeat_seq(hb_rec.as_ref(), expected) == args.prev_seq)
        }
        _ => false,
    };
    if !matched {
        return Ok(WriteStep::Done(None));
    }

    let new_epoch = LeaderEpochRecord {
        epoch: target_epoch,
        owner: args.owner,
        lease_ms: args.cfg.lease_ms,
        state: LEADER_STATE_ACTIVE,
    };
    let new_hb = LeaderHeartbeatRecord {
        epoch: target_epoch,
        seq: 1,
    };

    tx.set(args.epoch_key, &new_epoch.encode());
    tx.set(args.hb_key, &new_hb.encode());

    Ok(WriteStep::Commit(Some(target_epoch)))
}
