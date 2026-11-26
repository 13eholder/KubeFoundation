use std::time::Duration;

use tokio::time::Instant;

use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, FdbError, StepOutcome, TxBudget, WritePolicy, WriteStep, run_at};
use crate::layout::{LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord, Meta};
use crate::metrics::{TxOp, record_leader_state};

pub(super) enum ObserveOutcome<W1, W2> {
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

pub(super) async fn observe_and_watch(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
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
    let mut w = db.write_tx(TxOp::ElectionObserve, TxBudget::SinglePoint)?;

    loop {
        let res = run_at(w.deadline(), async {
            let tx = w.tx();
            let (epoch_raw, hb_raw) =
                futures::try_join!(tx.get(&epoch_key, false), tx.get(&hb_key, false))?;

            let epoch_rec = epoch_raw
                .as_deref()
                .map(|raw| LeaderEpochRecord::decode(raw, Meta::LeaderEpoch.name().as_bytes()))
                .transpose()?;
            let hb_rec = hb_raw
                .as_deref()
                .map(|raw| {
                    LeaderHeartbeatRecord::decode(raw, Meta::LeaderHeartbeat.name().as_bytes())
                })
                .transpose()?;

            let Some(epoch_rec) = epoch_rec else {
                record_leader_state(false, 0);
                return Ok(WriteStep::Done(ObserveOutcome::Campaign {
                    prev_epoch: 0,
                    prev_seq: 0,
                }));
            };

            record_leader_state(false, epoch_rec.epoch);
            let hb_seq = hb_rec
                .filter(|hb| hb.epoch == epoch_rec.epoch)
                .map_or(0, |hb| hb.seq);

            if epoch_rec.state == LEADER_STATE_VACANT {
                return Ok(WriteStep::Done(ObserveOutcome::Campaign {
                    prev_epoch: epoch_rec.epoch,
                    prev_seq: hb_seq,
                }));
            }

            let cur = (epoch_rec.epoch, hb_seq);
            if *observed != Some(cur) {
                *observed = Some(cur);
                *last_progress = Instant::now();
            }

            let lease = Duration::from_millis(cfg.lease_ms.max(epoch_rec.lease_ms));
            if last_progress.elapsed() >= lease {
                return Ok(WriteStep::Done(ObserveOutcome::Campaign {
                    prev_epoch: epoch_rec.epoch,
                    prev_seq: hb_seq,
                }));
            }

            let w_epoch = tx.watch(&epoch_key);
            let w_hb = tx.watch(&hb_key);
            Ok(WriteStep::Commit(ObserveOutcome::Wait {
                w_epoch,
                w_hb,
                deadline: *last_progress + lease,
            }))
        })
        .await;
        match w.step(WritePolicy::ReplaySafe, false, res, |_| {}).await? {
            StepOutcome::Retry => {}
            StepOutcome::Done(outcome) | StepOutcome::Committed { value: outcome, .. } => {
                return Ok(outcome);
            }
            StepOutcome::CommitUnknown => {
                w.timeout();
                return Err(Error::Timeout);
            }
        }
    }
}
