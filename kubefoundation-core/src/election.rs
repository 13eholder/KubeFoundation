mod campaign;
mod fence;
mod observe;
mod renew;
mod renewer;

use std::sync::Arc;
use std::time::Duration;

pub(crate) use campaign::campaign_until_leader;
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use campaign::{resolve_campaign_for_test, try_campaign};
pub(crate) use fence::LeaderFence;
pub(crate) use renew::confirm_leader;
use renew::renew_once;
pub(crate) use renewer::run as renew_loop;
use tokio::time::Instant;

use crate::Error;
use crate::fdb::{Fdb, StepOutcome, TxBudget, WritePolicy, WriteStep, run_at};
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
    let mut w = db.write_tx(
        TxOp::ElectionStepDown,
        TxBudget::Deadline(Instant::now() + timeout),
    )?;
    let stepped_down = loop {
        let res = run_at(w.deadline(), async {
            let tx = w.tx();
            let Some(raw) = tx.get(&epoch_key, false).await? else {
                return Ok(WriteStep::Done(false));
            };
            let mut rec = LeaderEpochRecord::decode(&raw, Meta::LeaderEpoch.name().as_bytes())?;
            if !fence.matches(&rec) {
                return Ok(WriteStep::Done(false));
            }
            rec.state = LEADER_STATE_VACANT;
            tx.set(&epoch_key, &rec.encode());
            Ok(WriteStep::Commit(true))
        })
        .await;
        match w.step(WritePolicy::ReplaySafe, false, res, |_| {}).await? {
            StepOutcome::Retry => {}
            StepOutcome::Done(done) | StepOutcome::Committed { value: done, .. } => break done,
            StepOutcome::CommitUnknown => {
                w.timeout();
                return Err(Error::Timeout);
            }
        }
    };
    if stepped_down {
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

fn is_transient(error: &Error) -> bool {
    matches!(error, Error::Timeout)
        || matches!(error, Error::Fdb(fdb_err) if fdb_err.is_retryable())
}
