use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::observe::{ObserveOutcome, observe_and_watch};
use super::{LeaderFence, Leadership, is_transient};
use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{
    Fdb, FdbError, SINGLE_OP_TIMEOUT, Tx, TxGuard, is_expired, retry_reason_from_fdb, timeout_opt,
};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord,
    Meta,
};
use crate::metrics::{
    LeaderTransition, RecoveryOutcome, RetryReason, TxOp, record_campaign_recovery,
    record_campaign_unknown, record_leader_state, record_leader_transition, record_tx_retry,
};
use crate::util::{sleep_or_stop, wait_flag};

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
    let max_attempts = db.max_attempts();
    let deadline = Instant::now() + SINGLE_OP_TIMEOUT;
    let (mut tx, mut guard) = db.begin_tx(TxOp::ElectionCampaign)?;
    if let Err(err) = tx.set_timeout(Some(deadline)) {
        guard.fail(&err);
        return Err(err);
    }
    for attempt in 1..=max_attempts {
        if is_expired(Some(deadline)) {
            guard.timeout();
            return Err(Error::Timeout);
        }
        let attempt_started = Instant::now();
        let Some(prepared_res) = timeout_opt(
            Some(deadline),
            prepare_campaign(&tx, &epoch_key, &hb_key, cfg, owner, prev_epoch, prev_seq),
        )
        .await
        else {
            guard.timeout();
            return Err(Error::Timeout);
        };
        let prepared = match prepared_res {
            Ok(prepared) => prepared,
            Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                if attempt >= max_attempts || is_expired(Some(deadline)) {
                    guard.timeout();
                    return Err(Error::Timeout);
                }
                let reason = retry_reason_from_fdb(&fdb_err);
                tx =
                    retry_campaign_step(tx.on_error(fdb_err), deadline, reason, &mut guard).await?;
                continue;
            }
            Err(error) => {
                guard.fail(&error);
                return Err(error);
            }
        };

        let Some(target_epoch) = prepared else {
            if is_expired(Some(deadline)) {
                guard.timeout();
                return Err(Error::Timeout);
            }
            guard.ok();
            return Ok(None);
        };

        let Some(commit_res) = timeout_opt(Some(deadline), tx.commit()).await else {
            guard.timeout();
            return Err(Error::Timeout);
        };
        match commit_res {
            Ok(_) => {
                if is_expired(Some(deadline)) {
                    guard.timeout();
                    return Err(Error::Timeout);
                }
                guard.ok();
                return Ok(Some(Leadership {
                    fence: Arc::new(LeaderFence::new(target_epoch, owner)),
                    lease_anchor: attempt_started,
                }));
            }
            Err(error) if error.is_retryable_not_committed() => {
                if attempt >= max_attempts || is_expired(Some(deadline)) {
                    guard.timeout();
                    return Err(Error::Timeout);
                }
                tx = retry_campaign_step(
                    error.on_error(),
                    deadline,
                    RetryReason::NotCommitted,
                    &mut guard,
                )
                .await?;
            }
            Err(error) if error.is_maybe_committed() => {
                drop(error);
                record_campaign_unknown();
                record_tx_retry(TxOp::ElectionCampaign, RetryReason::MaybeCommitted);
                guard.inc_attempt();
                let resolve_deadline = Instant::now() + CAMPAIGN_RESOLVE_TIMEOUT;
                let fresh = match db.recreate_tx(&guard) {
                    Ok(tx) => tx,
                    Err(e) => {
                        let err = Error::from(e);
                        guard.fail(&err);
                        record_campaign_recovery(RecoveryOutcome::Error);
                        return Err(err);
                    }
                };
                return resolve_campaign(
                    fresh,
                    &mut guard,
                    &epoch_key,
                    LeaderFence::new(target_epoch, owner),
                    attempt_started,
                    resolve_deadline,
                )
                .await;
            }
            Err(error) => {
                let err = error.into_error();
                guard.fail(&err);
                return Err(err);
            }
        }
    }
    unreachable!()
}

async fn retry_campaign_step<F>(
    fut: F,
    deadline: Instant,
    reason: RetryReason,
    guard: &mut TxGuard,
) -> Result<Tx, Error>
where
    F: Future<Output = Result<Tx, FdbError>>,
{
    record_tx_retry(TxOp::ElectionCampaign, reason);
    guard.inc_attempt();
    let Some(res) = timeout_opt(Some(deadline), fut).await else {
        guard.timeout();
        return Err(Error::Timeout);
    };
    match res {
        Ok(next) => Ok(next),
        Err(e) => {
            let err = Error::from(e);
            guard.fail(&err);
            Err(err)
        }
    }
}

async fn resolve_campaign_retry<F>(
    fut: F,
    deadline: Instant,
    reason: RetryReason,
    guard: &mut TxGuard,
) -> Result<Tx, Error>
where
    F: Future<Output = Result<Tx, FdbError>>,
{
    match retry_campaign_step(fut, deadline, reason, guard).await {
        Ok(tx) => Ok(tx),
        Err(err) => {
            let outcome = if matches!(err, Error::Timeout) {
                RecoveryOutcome::Timeout
            } else {
                RecoveryOutcome::Error
            };
            record_campaign_recovery(outcome);
            Err(err)
        }
    }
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
    guard: &mut TxGuard,
    epoch_key: &[u8],
    fence: LeaderFence,
    attempt_started: Instant,
    deadline: Instant,
) -> Result<Option<Leadership>, Error> {
    if let Err(err) = tx.set_timeout(Some(deadline)) {
        guard.fail(&err);
        let outcome = if matches!(err, Error::Timeout) {
            RecoveryOutcome::Timeout
        } else {
            RecoveryOutcome::Error
        };
        record_campaign_recovery(outcome);
        return Err(err);
    }
    loop {
        if is_expired(Some(deadline)) {
            guard.timeout();
            record_campaign_recovery(RecoveryOutcome::Timeout);
            return Err(Error::Timeout);
        }
        let Some(get_res) = timeout_opt(Some(deadline), tx.get(epoch_key, false)).await else {
            guard.timeout();
            record_campaign_recovery(RecoveryOutcome::Timeout);
            return Err(Error::Timeout);
        };
        let epoch_raw = match get_res {
            Ok(raw) => raw,
            Err(error) => {
                tx = resolve_campaign_retry(
                    tx.on_error(error),
                    deadline,
                    RetryReason::Retryable,
                    guard,
                )
                .await?;
                continue;
            }
        };
        if let Some(raw) = epoch_raw {
            let rec = match LeaderEpochRecord::decode(&raw) {
                Ok(rec) => rec,
                Err(err) => {
                    record_campaign_recovery(RecoveryOutcome::Error);
                    guard.fail(&err);
                    return Err(err);
                }
            };
            if fence.matches(&rec) {
                if is_expired(Some(deadline)) {
                    guard.timeout();
                    record_campaign_recovery(RecoveryOutcome::Timeout);
                    return Err(Error::Timeout);
                }
                guard.ok();
                record_campaign_recovery(RecoveryOutcome::Committed);
                return Ok(Some(Leadership {
                    fence: Arc::new(fence),
                    lease_anchor: attempt_started,
                }));
            }
            if rec.epoch >= fence.epoch() {
                if is_expired(Some(deadline)) {
                    guard.timeout();
                    record_campaign_recovery(RecoveryOutcome::Timeout);
                    return Err(Error::Timeout);
                }
                guard.ok();
                record_campaign_recovery(RecoveryOutcome::Aborted);
                return Ok(None);
            }
        }
        if let Err(err) = tx.add_write_conflict(epoch_key) {
            record_campaign_recovery(RecoveryOutcome::Error);
            guard.fail(&err);
            return Err(err);
        }
        let Some(commit_res) = timeout_opt(Some(deadline), tx.commit()).await else {
            guard.timeout();
            record_campaign_recovery(RecoveryOutcome::Timeout);
            return Err(Error::Timeout);
        };
        match commit_res {
            Ok(_) => {
                if is_expired(Some(deadline)) {
                    guard.timeout();
                    record_campaign_recovery(RecoveryOutcome::Timeout);
                    return Err(Error::Timeout);
                }
                guard.ok();
                record_campaign_recovery(RecoveryOutcome::Aborted);
                return Ok(None);
            }
            Err(error) => {
                let reason = retry_reason_from_fdb(&error);
                tx = resolve_campaign_retry(error.on_error(), deadline, reason, guard).await?;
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
    let (tx, mut guard) = db.begin_tx(TxOp::ElectionCampaign)?;
    resolve_campaign(
        tx,
        &mut guard,
        &epoch_key,
        LeaderFence::new(target_epoch, owner),
        Instant::now(),
        deadline,
    )
    .await
}
