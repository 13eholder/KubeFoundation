mod campaign;
mod fence;
mod observe;
mod renew;
mod renewer;

use std::sync::Arc;
use std::time::Duration;

pub(crate) use campaign::campaign_until_leader;
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use campaign::try_campaign;
pub(crate) use fence::LeaderFence;
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use observe::{ObserveOutcome, observe_and_watch};
pub(crate) use renew::confirm_leader;
use renew::renew_once;
pub(crate) use renewer::run as run_renewer;
use tokio::time::Instant;

use crate::Error;
use crate::fdb::{Fdb, TxBudget, WritePolicy, WriteStep};
use crate::layout::{LEADER_STATE_VACANT, Layout, LeaderEpochRecord, Meta};
use crate::metrics::{LeaderTransition, TxOp, record_leader_state, record_leader_transition};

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

pub(crate) async fn step_down(
    db: &Fdb,
    layout: &Layout,
    fence: &LeaderFence,
    timeout: Duration,
) -> Result<(), Error> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let res = db
        .write(
            TxOp::ElectionStepDown,
            WritePolicy::ReplaySafe,
            TxBudget::Deadline(Instant::now() + timeout),
            &(epoch_key.as_slice(), fence),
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
    if res.value {
        record_leader_state(false, fence.epoch());
        record_leader_transition(LeaderTransition::StepDown);
    }
    Ok(())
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
