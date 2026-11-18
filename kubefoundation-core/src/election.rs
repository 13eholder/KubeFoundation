use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::Error;
use crate::config::ElectionConfig;
use crate::fdb::{Fdb, Tx, TxCommitError, not_committed_error};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, LeaderHeartbeatRecord,
    Meta, SCHEMA_VERSION, decode_i64, encode_i64, encode_u64,
};
use crate::metrics::{
    LeaderTransition, RecoveryKind, RecoveryOutcome, RenewOutcome, RetryReason, TxOp,
    record_commit_recovery, record_commit_unknown, record_leader_renew, record_leader_state,
    record_leader_transition,
};

#[derive(Clone)]
pub(crate) struct Leadership {
    pub(crate) epoch: u64,
    pub(crate) owner: [u8; 16],
    pub(crate) lease_anchor: Instant,
    pub(crate) lost: watch::Sender<bool>,
}

pub(crate) fn mark_leadership_lost(lost: &watch::Sender<bool>, epoch: u64) {
    if !lost.send_replace(true) {
        record_leader_state(false, epoch);
        record_leader_transition(LeaderTransition::Lost);
    }
}

impl Leadership {
    pub(crate) fn mark_lost(&self) {
        mark_leadership_lost(&self.lost, self.epoch);
    }

    pub(crate) fn is_lost(&self) -> bool {
        *self.lost.borrow()
    }
}

enum ObserveOutcome<W1, W2> {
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

pub(crate) async fn ensure_cluster_meta(db: &Fdb, layout: &Layout) -> Result<i64, Error> {
    let max_attempts = db.max_attempts();
    let mut tx = db.tx(TxOp::ElectionMeta)?;
    for attempt in 1..=max_attempts {
        let existing = match prepare_cluster_meta(&tx, layout).await {
            Ok(result) => result,
            Err(error) => {
                tx = retry_write(tx, error, attempt, max_attempts).await?;
                continue;
            }
        };
        match existing {
            Some(base) => {
                tx.ok();
                return Ok(base);
            }
            None => match tx.commit().await {
                Ok(_) => {
                    let base = db
                        .read(TxOp::ElectionMeta, |tx| async move {
                            let raw = tx
                                .get(&layout.pack_meta_key(Meta::Base), false)
                                .await?
                                .ok_or_else(not_committed_error)?;
                            Ok(raw)
                        })
                        .await?;
                    return decode_i64(&base);
                }
                Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
            },
        }
    }
    unreachable!()
}

async fn prepare_cluster_meta(tx: &Tx, layout: &Layout) -> Result<Option<i64>, Error> {
    match tx.get(&layout.pack_meta_key(Meta::Base), false).await? {
        None => {
            let base = tx.get_read_version().await?;
            tx.set(&layout.pack_meta_key(Meta::Base), &encode_i64(base));
            tx.set(
                &layout.pack_meta_key(Meta::Schema),
                &encode_u64(SCHEMA_VERSION),
            );
            tx.set(&layout.pack_meta_key(Meta::CompactRevision), &encode_i64(0));
            Ok(None)
        }
        Some(base) => {
            let schema_raw = tx
                .get(&layout.pack_meta_key(Meta::Schema), false)
                .await?
                .ok_or_else(|| Error::data_loss("missing schema", b""))?;
            let schema = decode_i64(&schema_raw)?;
            if schema != SCHEMA_VERSION as i64 {
                tracing::error!(
                    "schema mismatch, expect {}, actual {}",
                    SCHEMA_VERSION,
                    schema
                );
                return Err(Error::Internal("schema mismatch".into()));
            }
            Ok(Some(decode_i64(&base)?))
        }
    }
}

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

async fn observe_and_watch(
    db: &Fdb,
    layout: &Layout,
    cfg: ElectionConfig,
    observed: &mut Option<(u64, u64)>,
    last_progress: &mut Instant,
) -> Result<
    ObserveOutcome<
        impl std::future::Future<Output = Result<(), crate::fdb::FdbError>>
        + Send
        + Sync
        + Unpin
        + use<>,
        impl std::future::Future<Output = Result<(), crate::fdb::FdbError>>
        + Send
        + Sync
        + Unpin
        + use<>,
    >,
    Error,
> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let max_attempts = db.max_attempts();
    let mut tx = db.tx(TxOp::ElectionObserve)?;

    for attempt in 1..=max_attempts {
        let (epoch_raw, hb_raw) =
            match futures::try_join!(tx.get(&epoch_key, false), tx.get(&hb_key, false)) {
                Ok(pair) => pair,
                Err(error) => {
                    tx = retry_write(tx, Error::Fdb(error), attempt, max_attempts).await?;
                    continue;
                }
            };

        let epoch_rec = epoch_raw
            .as_deref()
            .map(LeaderEpochRecord::decode)
            .transpose()?;
        let hb_rec = hb_raw
            .as_deref()
            .map(LeaderHeartbeatRecord::decode)
            .transpose()?;

        let Some(epoch_rec) = epoch_rec else {
            record_leader_state(false, 0);
            tx.ok();
            return Ok(ObserveOutcome::Campaign {
                prev_epoch: 0,
                prev_seq: 0,
            });
        };

        record_leader_state(false, epoch_rec.epoch);
        let hb_seq = hb_rec
            .filter(|hb| hb.epoch == epoch_rec.epoch)
            .map_or(0, |hb| hb.seq);

        if epoch_rec.state == LEADER_STATE_VACANT {
            tx.ok();
            return Ok(ObserveOutcome::Campaign {
                prev_epoch: epoch_rec.epoch,
                prev_seq: hb_seq,
            });
        }

        let cur = (epoch_rec.epoch, hb_seq);
        if *observed != Some(cur) {
            *observed = Some(cur);
            *last_progress = Instant::now();
        }

        let lease = Duration::from_millis(cfg.lease_ms.max(epoch_rec.lease_ms));
        if last_progress.elapsed() >= lease {
            tx.ok();
            return Ok(ObserveOutcome::Campaign {
                prev_epoch: epoch_rec.epoch,
                prev_seq: hb_seq,
            });
        }

        let w_epoch = tx.watch(&epoch_key);
        let w_hb = tx.watch(&hb_key);
        match tx.commit().await {
            Ok(_) => {
                return Ok(ObserveOutcome::Wait {
                    w_epoch,
                    w_hb,
                    deadline: *last_progress + lease,
                });
            }
            Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
        }
    }
    unreachable!()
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

pub(crate) async fn confirm_leader(
    db: &Fdb,
    layout: &Layout,
    leadership: &Leadership,
    self_fence: Duration,
) -> Result<Instant, Error> {
    loop {
        let Some(remaining) = remaining_lease(leadership.lease_anchor, self_fence) else {
            leadership.mark_lost();
            return Err(Error::LeadershipLost);
        };

        let attempt_started = Instant::now();
        match tokio::time::timeout(remaining, renew_once(db, layout, leadership)).await {
            Ok(Ok(())) => {
                let Some(rem) = remaining_lease(attempt_started, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Ok, rem);
                return Ok(attempt_started);
            }
            Ok(Err(Error::LeadershipLost)) | Err(_) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(leadership.lease_anchor, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(Error::LeadershipLost);
            }
            Ok(Err(error)) if is_transient(&error) => {
                tracing::warn!("leader startup renew failed, retrying: {error}");
                let Some(rem) = remaining_lease(leadership.lease_anchor, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Transient, rem);
                tokio::time::sleep(Duration::from_millis(50).min(rem)).await;
            }
            Ok(Err(error)) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(leadership.lease_anchor, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(error);
            }
        }
    }
}

pub(crate) async fn renew_loop(
    db: Fdb,
    layout: Layout,
    leadership: Leadership,
    cfg: ElectionConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    let mut last_ok = leadership.lease_anchor;
    let renew_interval = Duration::from_millis(cfg.renew_interval_ms);
    let self_fence = Duration::from_millis(cfg.self_fence_ms);
    let retry_backoff = Duration::from_millis(100).min(renew_interval);
    let mut next_renew = last_ok + renew_interval;
    let mut lost_rx = leadership.lost.subscribe();

    loop {
        if *stop.borrow() {
            return Ok(());
        }
        if *lost_rx.borrow() {
            return Err(Error::LeadershipLost);
        }
        if remaining_lease(last_ok, self_fence).is_none() {
            leadership.mark_lost();
            return Err(Error::LeadershipLost);
        }

        let deadline = next_renew.min(last_ok + self_fence);
        if Instant::now() < deadline {
            tokio::select! {
                biased;
                _ = wait_flag(&mut stop) => return Ok(()),
                _ = wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }

        let Some(remaining) = remaining_lease(last_ok, self_fence) else {
            leadership.mark_lost();
            return Err(Error::LeadershipLost);
        };

        let attempt_started = Instant::now();
        let renew_res = tokio::select! {
            biased;
            _ = wait_flag(&mut stop) => return Ok(()),
            _ = wait_flag(&mut lost_rx) => return Err(Error::LeadershipLost),
            res = tokio::time::timeout(remaining, renew_once(&db, &layout, &leadership)) => res,
        };

        match renew_res {
            Ok(Ok(())) => {
                last_ok = attempt_started;
                next_renew = last_ok + renew_interval;
                let Some(rem) = remaining_lease(last_ok, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Ok, rem);
            }
            Ok(Err(Error::LeadershipLost)) | Err(_) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(last_ok, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(Error::LeadershipLost);
            }
            Ok(Err(error)) if is_transient(&error) => {
                tracing::warn!("leader heartbeat renew failed: {error}");
                let Some(rem) = remaining_lease(last_ok, self_fence) else {
                    record_leader_renew(
                        attempt_started.elapsed(),
                        RenewOutcome::Lost,
                        Duration::ZERO,
                    );
                    leadership.mark_lost();
                    return Err(Error::LeadershipLost);
                };
                record_leader_renew(attempt_started.elapsed(), RenewOutcome::Transient, rem);
                next_renew = Instant::now() + retry_backoff;
            }
            Ok(Err(error)) => {
                record_leader_renew(
                    attempt_started.elapsed(),
                    RenewOutcome::Lost,
                    remaining_lease(last_ok, self_fence).unwrap_or(Duration::ZERO),
                );
                leadership.mark_lost();
                return Err(error);
            }
        }
    }
}

async fn renew_once(db: &Fdb, layout: &Layout, leadership: &Leadership) -> Result<(), Error> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let hb_key = layout.pack_meta_key(Meta::LeaderHeartbeat);
    let max_attempts = db.max_attempts();
    let mut tx = db.tx(TxOp::ElectionRenew)?;

    for attempt in 1..=max_attempts {
        if let Err(error) = prepare_renew(&tx, &epoch_key, &hb_key, leadership).await {
            tx = retry_write(tx, error, attempt, max_attempts).await?;
            continue;
        }

        match tx.commit().await {
            Ok(_) => return Ok(()),
            Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
        }
    }
    Err(Error::Timeout)
}

async fn prepare_renew(
    tx: &Tx,
    epoch_key: &[u8],
    hb_key: &[u8],
    leadership: &Leadership,
) -> Result<(), Error> {
    let (epoch_raw, hb_raw) = futures::try_join!(tx.get(epoch_key, false), tx.get(hb_key, false))?;
    let Some(epoch_raw) = epoch_raw else {
        return Err(Error::LeadershipLost);
    };
    let epoch_rec = LeaderEpochRecord::decode(&epoch_raw)?;
    if epoch_rec.state != LEADER_STATE_ACTIVE
        || epoch_rec.epoch != leadership.epoch
        || epoch_rec.owner != leadership.owner
    {
        return Err(Error::LeadershipLost);
    }

    let cur_seq = hb_raw
        .as_deref()
        .map(LeaderHeartbeatRecord::decode)
        .transpose()?
        .filter(|hb| hb.epoch == leadership.epoch)
        .map_or(0, |hb| hb.seq);

    tx.set(
        hb_key,
        &LeaderHeartbeatRecord {
            epoch: leadership.epoch,
            seq: cur_seq + 1,
        }
        .encode(),
    );
    Ok(())
}

pub(crate) async fn step_down(
    db: &Fdb,
    layout: &Layout,
    epoch: u64,
    owner: [u8; 16],
) -> Result<(), Error> {
    let epoch_key = layout.pack_meta_key(Meta::LeaderEpoch);
    let max_attempts = db.max_attempts();
    let mut tx = db.tx(TxOp::ElectionStepDown)?;
    for attempt in 1..=max_attempts {
        let active = match tx.get(&epoch_key, false).await {
            Ok(raw) => match raw.as_deref().map(LeaderEpochRecord::decode).transpose() {
                Ok(rec) => rec,
                Err(err) => {
                    tx.fail(&err);
                    return Err(err);
                }
            },
            Err(error) => {
                tx = retry_write(tx, Error::Fdb(error), attempt, max_attempts).await?;
                continue;
            }
        };
        let Some(mut rec) = active else {
            tx.ok();
            return Ok(());
        };
        if rec.epoch != epoch || rec.owner != owner || rec.state != LEADER_STATE_ACTIVE {
            tx.ok();
            return Ok(());
        }
        rec.state = LEADER_STATE_VACANT;
        tx.set(&epoch_key, &rec.encode());
        match tx.commit().await {
            Ok(_) => {
                record_leader_state(false, epoch);
                record_leader_transition(LeaderTransition::StepDown);
                return Ok(());
            }
            Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
        }
    }
    unreachable!()
}

fn remaining_lease(anchor: Instant, self_fence: Duration) -> Option<Duration> {
    self_fence
        .checked_sub(anchor.elapsed())
        .filter(|d| !d.is_zero())
}

fn is_transient(error: &Error) -> bool {
    matches!(error, Error::Timeout)
        || matches!(error, Error::Fdb(fdb_err) if fdb_err.is_retryable())
}

pub(crate) async fn wait_flag(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await
}

async fn sleep_or_stop(duration: Duration, stop: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        biased;
        _ = wait_flag(stop) => true,
        _ = tokio::time::sleep(duration) => false,
    }
}

async fn retry_write(
    tx: Tx,
    error: Error,
    attempt: usize,
    max_attempts: usize,
) -> Result<Tx, Error> {
    match error {
        Error::Fdb(error) if error.is_retryable() => {
            if attempt == max_attempts {
                tx.timeout();
                return Err(Error::Timeout);
            }
            Ok(tx.on_error(error, RetryReason::Retryable).await?)
        }
        error => {
            tx.fail(&error);
            Err(error)
        }
    }
}

async fn retry_commit(
    error: TxCommitError,
    attempt: usize,
    max_attempts: usize,
) -> Result<Tx, Error> {
    if !error.is_retryable() {
        return Err(error.into_error());
    }
    if attempt == max_attempts {
        error.timeout();
        return Err(Error::Timeout);
    }
    Ok(error.on_error().await?)
}
