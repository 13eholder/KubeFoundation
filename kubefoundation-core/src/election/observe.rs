// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::time::Instant;

use super::{heartbeat_seq, read_election_state};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, FdbError, TxBudget, TxOp, WritePolicy, WriteStep};
use crate::layout::{LEADER_STATE_VACANT, Layout, LeaderEpochRecord};
use crate::metrics::record_leader_state;

#[derive(Clone, Copy)]
pub(super) struct Observation {
    epoch: u64,
    seq: u64,
    last_progress: Instant,
}

impl Observation {
    fn wait_deadline(
        previous: Option<Self>,
        record: &LeaderEpochRecord,
        seq: u64,
        owner: [u8; 16],
        lease_ms: u64,
    ) -> Option<(Self, Instant)> {
        if record.state == LEADER_STATE_VACANT || record.owner == owner {
            return None;
        }
        let now = Instant::now();
        let observation = previous
            .filter(|old| old.epoch == record.epoch && old.seq == seq)
            .unwrap_or(Self {
                epoch: record.epoch,
                seq,
                last_progress: now,
            });
        let deadline =
            observation.last_progress + Duration::from_millis(lease_ms.max(record.lease_ms));
        (now < deadline).then_some((observation, deadline))
    }
}

pub(super) enum ObserveOutcome<W> {
    Campaign {
        prev_epoch: u64,
        prev_seq: u64,
    },
    Wait {
        observation: Observation,
        w_epoch: W,
        w_hb: W,
        deadline: Instant,
    },
}

/// Observes `leader_epoch` and `leader_heartbeat`, returning `Campaign` when vacant, absent,
/// owned by this process, or stalled past `max(cfg.lease_ms, record.lease_ms)`.
///
/// Otherwise registers FDB watches on both metadata keys until a change or lease deadline.
pub(super) async fn observe_and_watch(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
    owner: [u8; 16],
    previous: Option<Observation>,
) -> Result<
    ObserveOutcome<
        impl std::future::Future<Output = Result<(), FdbError>> + Send + Sync + Unpin + use<>,
    >,
    Error,
> {
    let outcome = db
        .write(
            TxOp::ElectionObserve,
            WritePolicy::ReplaySafe,
            TxBudget::Op,
            layout,
            |tx, layout| {
                Box::pin(async move {
                    let (epoch_rec, hb_rec) = read_election_state(tx, layout).await?;
                    let Some(record) = epoch_rec else {
                        return Ok(WriteStep::Done(ObserveOutcome::Campaign {
                            prev_epoch: 0,
                            prev_seq: 0,
                        }));
                    };
                    let epoch = record.epoch;
                    let seq = heartbeat_seq(hb_rec.as_ref(), epoch);
                    let Some((observation, deadline)) =
                        Observation::wait_deadline(previous, &record, seq, owner, cfg.lease_ms)
                    else {
                        return Ok(WriteStep::Done(ObserveOutcome::Campaign {
                            prev_epoch: epoch,
                            prev_seq: seq,
                        }));
                    };
                    Ok(WriteStep::Commit(ObserveOutcome::Wait {
                        observation,
                        w_epoch: tx.watch(layout.leader_epoch_key()),
                        w_hb: tx.watch(layout.leader_heartbeat_key()),
                        deadline,
                    }))
                })
            },
        )
        .await?;
    let epoch = match &outcome {
        ObserveOutcome::Campaign { prev_epoch, .. } => *prev_epoch,
        ObserveOutcome::Wait { observation, .. } => observation.epoch,
    };
    record_leader_state(false, epoch);
    Ok(outcome)
}

#[cfg(test)]
#[path = "../../tests/unit/election_observe.rs"]
mod tests;
