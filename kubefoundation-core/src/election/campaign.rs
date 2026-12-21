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
};
use crate::metrics::{LeaderTransition, record_leader_state, record_leader_transition};
use crate::util::{BG_RETRY_BACKOFF, fnv1a32, wait_flag};

const WATCH_ERROR_BACKOFF: Duration = Duration::from_millis(50);

pub(crate) async fn campaign_until_leader(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<Option<Leadership>, Error> {
    tokio::select! {
        biased;
        _ = wait_flag(&mut stop) => Ok(None),
        result = campaign_loop(db, layout, cfg) => result.map(Some),
    }
}

async fn campaign_loop(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
) -> Result<Leadership, Error> {
    let mut owner = [0u8; 16];
    getrandom::fill(&mut owner).map_err(|e| Error::Internal(format!("getrandom failed: {e}")))?;
    let mut observed = None;
    let mut attempt: u32 = 0;
    record_leader_state(false, 0);

    loop {
        let delay = match observe_and_watch(db, layout, cfg, owner, observed).await {
            Ok(ObserveOutcome::Wait {
                observation,
                w_epoch,
                w_hb,
                deadline,
            }) => {
                observed = Some(observation);
                let watch_err = tokio::select! {
                    biased;
                    res = w_epoch => res.is_err(),
                    res = w_hb => res.is_err(),
                    _ = tokio::time::sleep_until(deadline) => false,
                };
                if !watch_err {
                    continue;
                }
                WATCH_ERROR_BACKOFF
            }
            Ok(ObserveOutcome::Campaign {
                prev_epoch,
                prev_seq,
            }) => {
                observed = None;
                match try_campaign(db, layout, cfg, owner, prev_epoch, prev_seq).await {
                    Ok(Some(leadership)) => {
                        record_leader_state(true, leadership.fence.epoch());
                        record_leader_transition(LeaderTransition::Acquired);
                        return Ok(leadership);
                    }
                    Ok(None) => {
                        let mut seed = [0u8; 28];
                        seed[..16].copy_from_slice(&owner);
                        seed[16..24].copy_from_slice(&prev_epoch.to_le_bytes());
                        seed[24..].copy_from_slice(&attempt.to_le_bytes());
                        attempt = attempt.wrapping_add(1);
                        Duration::from_millis(5 + u64::from(fnv1a32(&seed) % 32))
                    }
                    Err(error) if error.is_transient() => {
                        tracing::warn!("election campaign failed, retrying: {error}");
                        BG_RETRY_BACKOFF
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error) if error.is_transient() => {
                tracing::warn!("election observe failed, retrying: {error}");
                BG_RETRY_BACKOFF
            }
            Err(error) => return Err(error),
        };
        tokio::time::sleep(delay).await;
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
    let first_attempt = Instant::now();
    let target_epoch = db
        .write(
            TxOp::ElectionCampaign,
            WritePolicy::ReplaySafe,
            TxBudget::Op,
            layout,
            |tx, layout| {
                Box::pin(prepare_campaign(
                    tx, layout, cfg, owner, prev_epoch, prev_seq,
                ))
            },
        )
        .await?;
    Ok(target_epoch.map(|target_epoch| Leadership {
        fence: Arc::new(LeaderFence::new(target_epoch, owner)),
        lease_anchor: first_attempt,
    }))
}

/// `ReplaySafe` CAS incrementing `epoch` to `prev_epoch + 1` with `LEADER_STATE_ACTIVE` and `seq = 1`.
///
/// Recognizes an already-committed `ACTIVE` record matching `(target_epoch, owner)` as idempotent success.
async fn prepare_campaign(
    tx: &Tx,
    layout: &Layout,
    cfg: ElectionConfig,
    owner: [u8; 16],
    prev_epoch: u64,
    prev_seq: u64,
) -> Result<WriteStep<Option<u64>>, Error> {
    let (epoch_rec, hb_rec) = read_election_state(tx, layout).await?;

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
                    && heartbeat_seq(hb_rec.as_ref(), expected) == prev_seq)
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

    tx.set(layout.leader_epoch_key(), &new_epoch.encode());
    tx.set(layout.leader_heartbeat_key(), &new_hb.encode());

    Ok(WriteStep::Commit(Some(target_epoch)))
}
