// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Single-cluster active-standby leader election, renewal, dual fencing, and graceful step-down.
//!
//! All coordination state lives in FDB `SUB_META` (`leader_epoch` and `leader_heartbeat`).

mod campaign;
mod fence;
mod observe;
mod renew;

use std::sync::Arc;
use std::time::Duration;

pub(crate) use campaign::campaign_until_leader;
pub(crate) use fence::LeaderFence;
pub(crate) use renew::{confirm_leader, run as run_renewer};
use tokio::time::Instant;

use crate::Error;
use crate::fdb::{Fdb, Tx, TxBudget, TxOp, WritePolicy, WriteStep};
use crate::layout::{LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord, Meta};
use crate::metrics::{LeaderTransition, record_leader_state, record_leader_transition};

#[derive(Clone)]
pub(crate) struct Leadership {
    pub(crate) fence: Arc<LeaderFence>,
    pub(crate) lease_anchor: Instant,
}

impl Leadership {
    pub(crate) fn remaining_or_lost(&self, self_fence: Duration) -> Result<Duration, Error> {
        remaining_lease_or_lost(self.lease_anchor, self_fence, &self.fence)
    }
}

const STEP_DOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Marks `leader_epoch` as [`LEADER_STATE_VACANT`] if `fence` still holds leadership,
/// allowing standbys to take over immediately without waiting for `lease_ms`.
pub(crate) async fn step_down(db: &Fdb, layout: &Layout, fence: &LeaderFence) -> Result<(), Error> {
    let stepped_down = db
        .write(
            TxOp::ElectionStepDown,
            WritePolicy::ReplaySafe,
            TxBudget::Deadline(Instant::now() + STEP_DOWN_TIMEOUT),
            &(layout.leader_epoch_key(), fence),
            |tx, &(epoch_key, fence)| {
                Box::pin(async move {
                    let Some(raw) = tx.get(epoch_key, false).await? else {
                        return Ok(WriteStep::Done(false));
                    };
                    let mut rec =
                        LeaderEpochRecord::decode(&raw, Meta::LeaderEpoch.name().as_bytes())?;
                    if !fence.matches(&rec) {
                        return Ok(WriteStep::Done(false));
                    }
                    rec.state = LEADER_STATE_VACANT;
                    tx.set(epoch_key, &rec.encode());
                    Ok(WriteStep::Commit(true))
                })
            },
        )
        .await?;
    if stepped_down {
        record_leader_state(false, fence.epoch());
        record_leader_transition(LeaderTransition::StepDown);
    } else {
        fence.mark_lost();
    }
    Ok(())
}

async fn read_election_state(
    tx: &Tx,
    layout: &Layout,
) -> Result<(Option<LeaderEpochRecord>, Option<LeaderHeartbeatRecord>), Error> {
    let (epoch_raw, hb_raw) = futures::try_join!(
        tx.get(layout.leader_epoch_key(), false),
        tx.get(layout.leader_heartbeat_key(), false)
    )?;
    let epoch_rec = epoch_raw
        .as_deref()
        .map(|raw| LeaderEpochRecord::decode(raw, Meta::LeaderEpoch.name().as_bytes()))
        .transpose()?;
    let hb_rec = hb_raw
        .as_deref()
        .map(|raw| LeaderHeartbeatRecord::decode(raw, Meta::LeaderHeartbeat.name().as_bytes()))
        .transpose()?;
    Ok((epoch_rec, hb_rec))
}

fn heartbeat_seq(hb: Option<&LeaderHeartbeatRecord>, epoch: u64) -> u64 {
    hb.filter(|hb| hb.epoch == epoch).map_or(0, |hb| hb.seq)
}

fn remaining_lease(anchor: Instant, self_fence: Duration) -> Option<Duration> {
    self_fence
        .checked_sub(anchor.elapsed())
        .filter(|d| !d.is_zero())
}

fn remaining_lease_or_lost(
    anchor: Instant,
    self_fence: Duration,
    fence: &LeaderFence,
) -> Result<Duration, Error> {
    remaining_lease(anchor, self_fence).ok_or_else(|| {
        fence.mark_lost();
        Error::LeadershipLost
    })
}
