mod campaign;
mod observe;
mod renew;

use std::time::Duration;

pub(crate) use campaign::campaign_until_leader;
#[allow(unused_imports)]
pub(crate) use campaign::try_campaign;
pub(crate) use renew::{confirm_leader, renew_once};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::Error;
use crate::fdb::{Fdb, Tx, TxCommitError, not_committed_error};
use crate::layout::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, Layout, LeaderEpochRecord, Meta, SCHEMA_VERSION,
    decode_i64, encode_i64, encode_u64,
};
use crate::metrics::{
    LeaderTransition, RetryReason, TxOp, record_leader_state, record_leader_transition,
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

pub(crate) fn remaining_lease(anchor: Instant, self_fence: Duration) -> Option<Duration> {
    self_fence
        .checked_sub(anchor.elapsed())
        .filter(|d| !d.is_zero())
}

pub(crate) fn is_transient(error: &Error) -> bool {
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
