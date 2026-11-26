use std::time::Duration;

use tokio::time::Instant;

use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, FdbError, TxBudget, WritePolicy, WriteStep};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord,
    Meta,
};
use crate::metrics::{TxOp, record_leader_state};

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
    let res = db
        .write(
            TxOp::ElectionObserve,
            WritePolicy::ReplaySafe,
            TxBudget::Op,
            &(
                epoch_key.as_slice(),
                hb_key.as_slice(),
                cfg,
                owner,
                *observed,
                *last_progress,
            ),
            |tx, &(epoch_key, hb_key, cfg, owner, cur_observed, cur_last_progress)| {
                Box::pin(async move {
                    let (epoch_raw, hb_raw) =
                        futures::try_join!(tx.get(epoch_key, false), tx.get(hb_key, false))?;

                    let epoch_rec = epoch_raw
                        .as_deref()
                        .map(|raw| {
                            LeaderEpochRecord::decode(raw, Meta::LeaderEpoch.name().as_bytes())
                        })
                        .transpose()?;
                    let hb_rec = hb_raw
                        .as_deref()
                        .map(|raw| {
                            LeaderHeartbeatRecord::decode(
                                raw,
                                Meta::LeaderHeartbeat.name().as_bytes(),
                            )
                        })
                        .transpose()?;

                    let Some(epoch_rec) = epoch_rec else {
                        return Ok(WriteStep::Done((
                            ObserveOutcome::Campaign {
                                prev_epoch: 0,
                                prev_seq: 0,
                            },
                            cur_observed,
                            cur_last_progress,
                            0,
                        )));
                    };

                    let observed_epoch = epoch_rec.epoch;
                    let hb_seq = hb_rec
                        .filter(|hb| hb.epoch == observed_epoch)
                        .map_or(0, |hb| hb.seq);

                    if epoch_rec.state == LEADER_STATE_VACANT
                        || (epoch_rec.state == LEADER_STATE_ACTIVE && epoch_rec.owner == owner)
                    {
                        return Ok(WriteStep::Done((
                            ObserveOutcome::Campaign {
                                prev_epoch: observed_epoch,
                                prev_seq: hb_seq,
                            },
                            cur_observed,
                            cur_last_progress,
                            observed_epoch,
                        )));
                    }

                    let cur = (observed_epoch, hb_seq);
                    let (next_observed, next_last_progress) = if cur_observed != Some(cur) {
                        (Some(cur), Instant::now())
                    } else {
                        (cur_observed, cur_last_progress)
                    };

                    let lease = Duration::from_millis(cfg.lease_ms.max(epoch_rec.lease_ms));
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

                    let w_epoch = tx.watch(epoch_key);
                    let w_hb = tx.watch(hb_key);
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
    let (outcome, next_observed, next_last_progress, observed_epoch) = res.value;
    record_leader_state(false, observed_epoch);
    *observed = next_observed;
    *last_progress = next_last_progress;
    Ok(outcome)
}
