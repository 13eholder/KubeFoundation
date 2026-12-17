// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::time::Instant;

use super::{heartbeat_seq, read_election_state};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, FdbError, TxBudget, TxOp, WritePolicy, WriteStep};
use crate::layout::{LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, Meta};
use crate::metrics::record_leader_state;

pub(crate) enum ObserveOutcome<W1, W2> {
    Campaign {
        prev_epoch: u64,
        prev_seq: u64,
    },
    Wait {
        w_epoch: W1,
        w_hb: W2,
        deadline: Instant,
    },
}

struct ObserveArgs<'a> {
    epoch_key: &'a [u8],
    hb_key: &'a [u8],
    cfg: ElectionConfig,
    owner: [u8; 16],
    observed: Option<(u64, u64)>,
    last_progress: Instant,
}

pub(crate) async fn observe_and_watch(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
    owner: [u8; 16],
    observed: &mut Option<(u64, u64)>,
    last_progress: &mut Instant,
) -> Result<
    ObserveOutcome<
        impl std::future::Future<Output = Result<(), FdbError>> + Send + Sync + Unpin + use<>,
        impl std::future::Future<Output = Result<(), FdbError>> + Send + Sync + Unpin + use<>,
    >,
    Error,
> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let args = ObserveArgs {
        epoch_key: epoch_key.as_slice(),
        hb_key: hb_key.as_slice(),
        cfg,
        owner,
        observed: *observed,
        last_progress: *last_progress,
    };
    let (outcome, next_observed, next_last_progress, observed_epoch) = db
        .write(
            TxOp::ElectionObserve,
            WritePolicy::ReplaySafe,
            TxBudget::Op,
            &args,
            |tx, args| {
                Box::pin(async move {
                    let (epoch_rec, hb_rec) =
                        read_election_state(tx, args.epoch_key, args.hb_key).await?;

                    let Some(epoch_rec) = epoch_rec else {
                        return Ok(WriteStep::Done((
                            ObserveOutcome::Campaign {
                                prev_epoch: 0,
                                prev_seq: 0,
                            },
                            args.observed,
                            args.last_progress,
                            0,
                        )));
                    };

                    let observed_epoch = epoch_rec.epoch;
                    let hb_seq = heartbeat_seq(hb_rec.as_ref(), observed_epoch);

                    if epoch_rec.state == LEADER_STATE_VACANT
                        || (epoch_rec.state == LEADER_STATE_ACTIVE && epoch_rec.owner == args.owner)
                    {
                        return Ok(WriteStep::Done((
                            ObserveOutcome::Campaign {
                                prev_epoch: observed_epoch,
                                prev_seq: hb_seq,
                            },
                            args.observed,
                            args.last_progress,
                            observed_epoch,
                        )));
                    }

                    let cur = (observed_epoch, hb_seq);
                    let (next_observed, next_last_progress) = if args.observed != Some(cur) {
                        (Some(cur), Instant::now())
                    } else {
                        (args.observed, args.last_progress)
                    };

                    let lease = Duration::from_millis(args.cfg.lease_ms.max(epoch_rec.lease_ms));
                    if next_last_progress.elapsed() >= lease {
                        return Ok(WriteStep::Done((
                            ObserveOutcome::Campaign {
                                prev_epoch: observed_epoch,
                                prev_seq: hb_seq,
                            },
                            next_observed,
                            next_last_progress,
                            observed_epoch,
                        )));
                    }

                    let w_epoch = tx.watch(args.epoch_key);
                    let w_hb = tx.watch(args.hb_key);
                    Ok(WriteStep::Commit((
                        ObserveOutcome::Wait {
                            w_epoch,
                            w_hb,
                            deadline: next_last_progress + lease,
                        },
                        next_observed,
                        next_last_progress,
                        observed_epoch,
                    )))
                })
            },
        )
        .await?;
    record_leader_state(false, observed_epoch);
    *observed = next_observed;
    *last_progress = next_last_progress;
    Ok(outcome)
}
