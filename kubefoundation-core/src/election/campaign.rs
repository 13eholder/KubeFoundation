use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::observe::{ObserveOutcome, observe_and_watch};
use super::{LeaderFence, Leadership, is_transient};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, StepOutcome, Tx, TxBudget, WritePolicy, WriteStep, WriteTx, run_at};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord,
    Meta,
};
use crate::metrics::{
    LeaderTransition, RecoveryOutcome, RetryReason, TxOp, record_campaign_recovery,
    record_campaign_unknown, record_leader_state, record_leader_transition, record_tx_retry,
};
use crate::util::{sleep_or_stop, wait_stop};

const CAMPAIGN_RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);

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
                res = observe_and_watch(db, layout, cfg, &mut observed, &mut last_progress) => res,
            }
        };

        let outcome = match observe_result {
            Ok(outcome) => outcome,
            Err(error) if is_transient(&error) => {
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
                    Err(error) if is_transient(&error) => {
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
    let mut writer = db.write_tx(TxOp::ElectionCampaign, TxBudget::SinglePoint)?;
    loop {
        let attempt_started = Instant::now();
        let res = run_at(
            writer.deadline(),
            prepare_campaign(
                writer.tx(),
                &epoch_key,
                &hb_key,
                cfg,
                owner,
                prev_epoch,
                prev_seq,
            ),
        )
        .await
        .map(|target| match target {
            Some(target_epoch) => WriteStep::Commit(Some(target_epoch)),
            None => WriteStep::Done(None),
        });
        match writer
            .step(WritePolicy::AtMostOnce, false, res, |_| {})
            .await?
        {
            StepOutcome::Retry => {}
            StepOutcome::Done(_) => return Ok(None),
            StepOutcome::Committed {
                value: Some(target_epoch),
                ..
            } => {
                return Ok(Some(Leadership {
                    fence: Arc::new(LeaderFence::new(target_epoch, owner)),
                    lease_anchor: attempt_started,
                }));
            }
            StepOutcome::Committed { value: None, .. } => return Ok(None),
            StepOutcome::CommitUnknown => {
                record_campaign_unknown();
                record_tx_retry(TxOp::ElectionCampaign, RetryReason::MaybeCommitted);
                let resolve_deadline = Instant::now() + CAMPAIGN_RESOLVE_TIMEOUT;
                let resolver = match writer.into_deadline_only(resolve_deadline) {
                    Ok(resolver) => resolver,
                    Err(err) => {
                        record_recovery_error(&err);
                        return Err(err);
                    }
                };
                return resolve_campaign(
                    resolver,
                    &epoch_key,
                    LeaderFence::new(prev_epoch + 1, owner),
                    attempt_started,
                )
                .await;
            }
        }
    }
}

fn record_recovery_error(err: &Error) {
    let outcome = if matches!(err, Error::Timeout) {
        RecoveryOutcome::Timeout
    } else {
        RecoveryOutcome::Error
    };
    record_campaign_recovery(outcome);
}

async fn prepare_campaign(
    tx: &Tx,
    epoch_key: &[u8],
    hb_key: &[u8],
    cfg: ElectionConfig,
    owner: [u8; 16],
    prev_epoch: u64,
    prev_seq: u64,
) -> Result<Option<u64>, Error> {
    let (epoch_raw, hb_raw) = futures::try_join!(tx.get(epoch_key, false), tx.get(hb_key, false))?;

    let epoch_rec = epoch_raw
        .as_deref()
        .map(|raw| LeaderEpochRecord::decode(raw, Meta::LeaderEpoch.name().as_bytes()))
        .transpose()?;
    let hb_rec = hb_raw
        .as_deref()
        .map(|raw| LeaderHeartbeatRecord::decode(raw, Meta::LeaderHeartbeat.name().as_bytes()))
        .transpose()?;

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
        return Ok(None);
    }

    let target_epoch = prev_epoch + 1;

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

    Ok(Some(target_epoch))
}

async fn resolve_campaign(
    mut writer: WriteTx<'_>,
    epoch_key: &[u8],
    fence: LeaderFence,
    attempt_started: Instant,
) -> Result<Option<Leadership>, Error> {
    loop {
        let res = run_at(writer.deadline(), async {
            let tx = writer.tx();
            if let Some(raw) = tx.get(epoch_key, false).await? {
                let rec = LeaderEpochRecord::decode(&raw, Meta::LeaderEpoch.name().as_bytes())?;
                if fence.matches(&rec) {
                    return Ok(WriteStep::Done(true));
                }
                if rec.epoch >= fence.epoch() {
                    return Ok(WriteStep::Done(false));
                }
            }
            tx.add_write_conflict(epoch_key)?;
            Ok(WriteStep::Commit(false))
        })
        .await;
        match writer
            .step(WritePolicy::ReplaySafe, false, res, |_| {})
            .await
        {
            Ok(StepOutcome::Retry) => {}
            Ok(StepOutcome::Done(true)) => {
                record_campaign_recovery(RecoveryOutcome::Committed);
                return Ok(Some(Leadership {
                    fence: Arc::new(fence),
                    lease_anchor: attempt_started,
                }));
            }
            Ok(StepOutcome::Done(false)) | Ok(StepOutcome::Committed { .. }) => {
                record_campaign_recovery(RecoveryOutcome::Aborted);
                return Ok(None);
            }
            Ok(StepOutcome::CommitUnknown) => {
                writer.timeout();
                record_campaign_recovery(RecoveryOutcome::Timeout);
                return Err(Error::Timeout);
            }
            Err(err) => {
                record_recovery_error(&err);
                return Err(err);
            }
        }
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) async fn resolve_campaign_for_test(
    db: &Fdb,
    layout: &Layout,
    target_epoch: u64,
    owner: [u8; 16],
    deadline: Instant,
) -> Result<Option<Leadership>, Error> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let writer = match db.write_tx(TxOp::ElectionCampaign, TxBudget::DeadlineOnly(deadline)) {
        Ok(writer) => writer,
        Err(err) => {
            record_recovery_error(&err);
            return Err(err);
        }
    };
    resolve_campaign(
        writer,
        &epoch_key,
        LeaderFence::new(target_epoch, owner),
        Instant::now(),
    )
    .await
}
