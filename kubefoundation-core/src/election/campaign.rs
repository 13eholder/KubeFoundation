use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::observe::{ObserveOutcome, observe_and_watch};
use super::{Leadership, is_transient, retry_commit, retry_write, sleep_or_stop, wait_flag};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, Tx};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord,
    Meta,
};
use crate::metrics::{
    LeaderTransition, RecoveryKind, RecoveryOutcome, RetryReason, TxOp, record_commit_recovery,
    record_commit_unknown, record_leader_state, record_leader_transition,
};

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
                _ = wait_flag(&mut stop_obs) => return Ok(None),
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
                    _ = stop.changed() => return Ok(None),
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
                        _ = wait_flag(&mut stop_camp) => return Ok(None),
                        res = try_campaign(db, layout, cfg, owner, prev_epoch, prev_seq) => res,
                    }
                };
                match campaign_result {
                    Ok(Some(leadership)) => {
                        record_leader_state(true, leadership.epoch);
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
    let max_attempts = db.max_attempts();

    let mut tx = db.tx(TxOp::ElectionCampaign)?;
    for attempt in 1..=max_attempts {
        let attempt_started = Instant::now();
        let prepared = match prepare_campaign(
            &tx, &epoch_key, &hb_key, cfg, owner, prev_epoch, prev_seq,
        )
        .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                tx = retry_write(tx, error, attempt, max_attempts).await?;
                continue;
            }
        };

        let Some(target_epoch) = prepared else {
            tx.ok();
            return Ok(None);
        };

        match tx.commit().await {
            Ok(_) => {
                return Ok(Some(Leadership {
                    epoch: target_epoch,
                    owner,
                    lease_anchor: attempt_started,
                    lost: watch::channel(false).0,
                }));
            }
            Err(error) if error.is_retryable_not_committed() => {
                tx = retry_commit(error, attempt, max_attempts).await?;
            }
            Err(error) if error.is_maybe_committed() => {
                record_commit_unknown(RecoveryKind::Campaign);
                tx = error.on_error().await?;
                return resolve_campaign(tx, &epoch_key, owner, target_epoch, attempt_started)
                    .await;
            }
            Err(error) => return Err(error.into_error()),
        }
    }
    unreachable!()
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
        .map(LeaderEpochRecord::decode)
        .transpose()?;
    let hb_rec = hb_raw
        .as_deref()
        .map(LeaderHeartbeatRecord::decode)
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
    mut tx: Tx,
    epoch_key: &[u8],
    owner: [u8; 16],
    target_epoch: u64,
    attempt_started: Instant,
) -> Result<Option<Leadership>, Error> {
    loop {
        let epoch_raw = match tx.get(epoch_key, false).await {
            Ok(raw) => raw,
            Err(error) => {
                tx = match tx.on_error(error, RetryReason::Retryable).await {
                    Ok(tx) => tx,
                    Err(err) => {
                        record_commit_recovery(RecoveryKind::Campaign, RecoveryOutcome::Error);
                        return Err(err.into());
                    }
                };
                continue;
            }
        };
        if let Some(raw) = epoch_raw {
            let rec = match LeaderEpochRecord::decode(&raw) {
                Ok(rec) => rec,
                Err(err) => {
                    record_commit_recovery(RecoveryKind::Campaign, RecoveryOutcome::Error);
                    tx.fail(&err);
                    return Err(err);
                }
            };
            if rec.epoch == target_epoch && rec.owner == owner && rec.state == LEADER_STATE_ACTIVE {
                tx.ok();
                record_commit_recovery(RecoveryKind::Campaign, RecoveryOutcome::Committed);
                return Ok(Some(Leadership {
                    epoch: target_epoch,
                    owner,
                    lease_anchor: attempt_started,
                    lost: watch::channel(false).0,
                }));
            }
            if rec.epoch >= target_epoch {
                tx.ok();
                record_commit_recovery(RecoveryKind::Campaign, RecoveryOutcome::Aborted);
                return Ok(None);
            }
        }
        if let Err(err) = tx.add_write_conflict(epoch_key) {
            record_commit_recovery(RecoveryKind::Campaign, RecoveryOutcome::Error);
            tx.fail(&err);
            return Err(err);
        }
        match tx.commit().await {
            Ok(_) => {
                record_commit_recovery(RecoveryKind::Campaign, RecoveryOutcome::Aborted);
                return Ok(None);
            }
            Err(error) => {
                tx = match error.on_error().await {
                    Ok(tx) => tx,
                    Err(err) => {
                        record_commit_recovery(RecoveryKind::Campaign, RecoveryOutcome::Error);
                        return Err(err.into());
                    }
                };
            }
        }
    }
}
