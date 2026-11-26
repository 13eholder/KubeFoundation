mod error;
mod tx;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

pub(crate) use error::retry_reason_from_fdb;
use foundationdb::api::NetworkAutoStop;
pub(crate) use foundationdb::options::{MutationType, StreamingMode};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, KeySelector, RangeOption};
use tokio::time::{Instant as TokioInstant, timeout_at};
use tx::apply_tx_timeout;
pub(crate) use tx::{Tx, TxCounters, TxGuard};

use crate::Error;
use crate::metrics::{RetryReason, TxOp, record_tx_retry};
use crate::rev::CommitVersion;

pub(crate) const SINGLE_OP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxBudget {
    SinglePoint,
    Deadline(TokioInstant),
    DeadlineOnly(TokioInstant),
    Unbounded,
}

impl TxBudget {
    fn deadline(self) -> Option<TokioInstant> {
        match self {
            TxBudget::SinglePoint => Some(TokioInstant::now() + SINGLE_OP_TIMEOUT),
            TxBudget::Deadline(deadline) | TxBudget::DeadlineOnly(deadline) => Some(deadline),
            TxBudget::Unbounded => None,
        }
    }

    fn bounded_attempts(self) -> bool {
        !matches!(self, TxBudget::DeadlineOnly(_))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WritePolicy {
    AtMostOnce,
    ReplaySafe,
}

pub(crate) enum WriteStep<T> {
    Commit(T),
    Done(T),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommitEvidence {
    NoStamp {
        committed_version: i64,
    },
    Stamp {
        commit: CommitVersion,
        committed_version: i64,
    },
    StampMissing {
        committed_version: i64,
    },
}

impl CommitEvidence {
    pub(crate) fn committed_version(self) -> i64 {
        match self {
            CommitEvidence::NoStamp { committed_version }
            | CommitEvidence::Stamp {
                committed_version, ..
            }
            | CommitEvidence::StampMissing { committed_version } => committed_version,
        }
    }

    pub(crate) fn stamp(self) -> Option<CommitVersion> {
        match self {
            CommitEvidence::Stamp { commit, .. } => Some(commit),
            CommitEvidence::NoStamp { .. } | CommitEvidence::StampMissing { .. } => None,
        }
    }
}

#[derive(Debug)]
pub(crate) enum StepOutcome<T> {
    Retry,
    Done(T),
    Committed { value: T, evidence: CommitEvidence },
    CommitUnknown,
}

pub(crate) enum ReadOutcome<T> {
    Retry,
    Done(T),
}

pub(crate) fn is_expired(deadline: Option<TokioInstant>) -> bool {
    deadline.is_some_and(|d| TokioInstant::now() >= d)
}

fn check_budget(deadline: Option<TokioInstant>, guard: &mut TxGuard) -> Result<(), Error> {
    if is_expired(deadline) {
        guard.timeout();
        return Err(Error::Timeout);
    }
    Ok(())
}

pub(crate) async fn timeout_opt<F>(deadline: Option<TokioInstant>, fut: F) -> Option<F::Output>
where
    F: Future,
{
    match deadline {
        Some(deadline) => timeout_at(deadline, fut).await.ok(),
        None => Some(fut.await),
    }
}

pub(crate) async fn run_at<T>(
    deadline: Option<TokioInstant>,
    fut: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match deadline {
        Some(deadline) => match timeout_at(deadline, fut).await {
            Ok(res) if TokioInstant::now() < deadline => res,
            _ => Err(Error::Timeout),
        },
        None => fut.await,
    }
}

async fn drive_retry(
    db: &Fdb,
    guard: &mut TxGuard,
    attempt: &mut usize,
    deadline: Option<TokioInstant>,
    bounded_attempts: bool,
    reason: RetryReason,
    on_error: impl Future<Output = Result<Tx, FdbError>>,
) -> Result<Tx, Error> {
    if (bounded_attempts && *attempt >= db.max_attempts) || is_expired(deadline) {
        guard.timeout();
        return Err(Error::Timeout);
    }
    record_tx_retry(guard.op(), reason);
    guard.inc_attempt();
    let Some(on_err_res) = timeout_opt(deadline, on_error).await else {
        guard.timeout();
        return Err(Error::Timeout);
    };
    let next = match on_err_res {
        Ok(next) => next,
        Err(err) => {
            let error = Error::from(err);
            guard.fail(&error);
            return Err(error);
        }
    };
    check_budget(deadline, guard)?;
    *attempt += 1;
    Ok(next)
}

pub(crate) struct ReadTx<'a> {
    db: &'a Fdb,
    tx: Option<Tx>,
    guard: TxGuard,
    attempt: usize,
    deadline: Option<TokioInstant>,
    bounded_attempts: bool,
}

impl ReadTx<'_> {
    pub(crate) fn tx(&self) -> &Tx {
        self.tx.as_ref().expect("read transaction missing")
    }

    pub(crate) fn deadline(&self) -> Option<TokioInstant> {
        self.deadline
    }

    pub(crate) async fn step<T>(
        &mut self,
        result: Result<T, Error>,
    ) -> Result<ReadOutcome<T>, Error> {
        let tx = self.tx.take().expect("read transaction missing");
        match result {
            Ok(value) => {
                check_budget(self.deadline, &mut self.guard)?;
                self.guard.ok();
                Ok(ReadOutcome::Done(value))
            }
            Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                let reason = retry_reason_from_fdb(&fdb_err);
                let next = drive_retry(
                    self.db,
                    &mut self.guard,
                    &mut self.attempt,
                    self.deadline,
                    self.bounded_attempts,
                    reason,
                    tx.on_error(fdb_err),
                )
                .await?;
                self.tx = Some(next);
                Ok(ReadOutcome::Retry)
            }
            Err(error) => {
                self.guard.fail(&error);
                Err(error)
            }
        }
    }
}

pub(crate) struct WriteTx<'a> {
    db: &'a Fdb,
    tx: Option<Tx>,
    guard: TxGuard,
    attempt: usize,
    deadline: Option<TokioInstant>,
    bounded_attempts: bool,
}

impl<'a> WriteTx<'a> {
    pub(crate) fn tx(&self) -> &Tx {
        self.tx.as_ref().expect("write transaction missing")
    }

    pub(crate) fn deadline(&self) -> Option<TokioInstant> {
        self.deadline
    }

    pub(crate) fn timeout(&mut self) {
        self.guard.timeout();
    }

    pub(crate) fn into_deadline_only(
        mut self,
        deadline: TokioInstant,
    ) -> Result<WriteTx<'a>, Error> {
        self.guard.inc_attempt();
        let (tx, guard, deadline, bounded_attempts) = self
            .db
            .init_tx_with_guard(self.guard, TxBudget::DeadlineOnly(deadline))?;
        Ok(WriteTx {
            db: self.db,
            tx: Some(tx),
            guard,
            attempt: self.attempt + 1,
            deadline,
            bounded_attempts,
        })
    }

    pub(crate) async fn step<T>(
        &mut self,
        policy: WritePolicy,
        fetch_versionstamp: bool,
        result: Result<WriteStep<T>, Error>,
        mut on_in_commit: impl FnMut(bool),
    ) -> Result<StepOutcome<T>, Error> {
        let tx = self.tx.take().expect("write transaction missing");
        let value = match result {
            Ok(WriteStep::Done(value)) => {
                check_budget(self.deadline, &mut self.guard)?;
                self.guard.ok();
                return Ok(StepOutcome::Done(value));
            }
            Ok(WriteStep::Commit(value)) => {
                check_budget(self.deadline, &mut self.guard)?;
                value
            }
            Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                let reason = retry_reason_from_fdb(&fdb_err);
                let next = drive_retry(
                    self.db,
                    &mut self.guard,
                    &mut self.attempt,
                    self.deadline,
                    self.bounded_attempts,
                    reason,
                    tx.on_error(fdb_err),
                )
                .await?;
                self.tx = Some(next);
                return Ok(StepOutcome::Retry);
            }
            Err(error) => {
                self.guard.fail(&error);
                return Err(error);
            }
        };

        let Some((commit_res, versionstamp)) = timeout_opt(self.deadline, async {
            if self.guard.tracks_approx_size()
                && let Ok(size) = tx.get_approximate_size().await
            {
                self.guard.record_approx_size(size);
            }
            let versionstamp = fetch_versionstamp.then(|| tx.get_versionstamp());
            on_in_commit(true);
            let commit_res = tx.commit().await;
            (commit_res, versionstamp)
        })
        .await
        else {
            self.guard.timeout();
            return Err(Error::Timeout);
        };

        match commit_res {
            Ok(committed) => {
                let committed_version = match committed.committed_version() {
                    Ok(cv) => cv,
                    Err(err) => {
                        self.guard.fail(&err);
                        return Err(err);
                    }
                };
                let evidence = match versionstamp {
                    Some(vs) => match timeout_opt(self.deadline, vs).await {
                        Some(Ok(stamp)) => {
                            let vs10: [u8; 10] = stamp
                                .as_ref()
                                .try_into()
                                .expect("committed versionstamp must contain 10 bytes");
                            CommitEvidence::Stamp {
                                commit: CommitVersion::from_vs10(&vs10),
                                committed_version,
                            }
                        }
                        Some(Err(_)) | None => match policy {
                            WritePolicy::AtMostOnce => return Ok(StepOutcome::CommitUnknown),
                            WritePolicy::ReplaySafe => {
                                CommitEvidence::StampMissing { committed_version }
                            }
                        },
                    },
                    None => CommitEvidence::NoStamp { committed_version },
                };
                check_budget(self.deadline, &mut self.guard)?;
                self.guard.ok();
                Ok(StepOutcome::Committed { value, evidence })
            }
            Err(error) => {
                if error.is_retryable_not_committed() {
                    on_in_commit(false);
                }
                let can_retry = match policy {
                    WritePolicy::AtMostOnce => error.is_retryable_not_committed(),
                    WritePolicy::ReplaySafe => error.is_retryable(),
                };
                if !can_retry {
                    if policy == WritePolicy::AtMostOnce && error.is_maybe_committed() {
                        return Ok(StepOutcome::CommitUnknown);
                    }
                    let err = error.into_error();
                    self.guard.fail(&err);
                    return Err(err);
                }
                let reason = retry_reason_from_fdb(&error);
                let next = drive_retry(
                    self.db,
                    &mut self.guard,
                    &mut self.attempt,
                    self.deadline,
                    self.bounded_attempts,
                    reason,
                    error.on_error(),
                )
                .await?;
                self.tx = Some(next);
                Ok(StepOutcome::Retry)
            }
        }
    }
}

pub(crate) fn start(cluster_file: &str) -> Result<(NetworkAutoStop, Database), FdbError> {
    let network = unsafe { foundationdb::boot() };
    let database = Database::new(Some(cluster_file))?;
    Ok((network, database))
}

#[derive(Clone)]
pub(crate) struct Fdb {
    db: Arc<Database>,
    _net: Arc<NetworkAutoStop>,
    max_attempts: usize,
}

impl Fdb {
    pub(crate) fn new(db: Database, net: Arc<NetworkAutoStop>, max_attempts: usize) -> Self {
        Self {
            db: Arc::new(db),
            _net: net,
            max_attempts,
        }
    }

    fn create_instrumented_trx(
        &self,
        metrics: TransactionMetrics,
    ) -> Result<Transaction, FdbError> {
        self.db.create_instrumented_trx(metrics).map_err(|err| {
            err.get_fdb_error()
                .expect("create_instrumented_trx returned non-fdb error")
        })
    }

    fn init_tx_with_guard(
        &self,
        mut guard: TxGuard,
        budget: TxBudget,
    ) -> Result<(Tx, TxGuard, Option<TokioInstant>, bool), Error> {
        let deadline = budget.deadline();
        let inner = match self.create_instrumented_trx(guard.metrics()) {
            Ok(inner) => inner,
            Err(err) => {
                let error = Error::from(err);
                guard.fail(&error);
                return Err(error);
            }
        };
        if let Err(err) = apply_tx_timeout(&inner, deadline) {
            guard.fail(&err);
            return Err(err);
        }
        Ok((Tx { inner }, guard, deadline, budget.bounded_attempts()))
    }

    fn init_tx(
        &self,
        op: TxOp,
        budget: TxBudget,
    ) -> Result<(Tx, TxGuard, Option<TokioInstant>, bool), Error> {
        self.init_tx_with_guard(TxGuard::new(op), budget)
    }

    pub(crate) fn read_tx(&self, op: TxOp, budget: TxBudget) -> Result<ReadTx<'_>, Error> {
        let (tx, guard, deadline, bounded_attempts) = self.init_tx(op, budget)?;
        Ok(ReadTx {
            db: self,
            tx: Some(tx),
            guard,
            attempt: 1,
            deadline,
            bounded_attempts,
        })
    }

    pub(crate) fn write_tx(&self, op: TxOp, budget: TxBudget) -> Result<WriteTx<'_>, Error> {
        let (tx, guard, deadline, bounded_attempts) = self.init_tx(op, budget)?;
        Ok(WriteTx {
            db: self,
            tx: Some(tx),
            guard,
            attempt: 1,
            deadline,
            bounded_attempts,
        })
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, FdbError> {
        self.db.get_main_thread_busyness().await
    }

    pub(crate) async fn health_check(&self) -> Result<(), FdbError> {
        self.db.perform_no_op().await
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl WriteTx<'_> {
    pub(crate) fn guard(&self) -> &TxGuard {
        &self.guard
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Fdb {
    pub(crate) fn tx(&self, op: TxOp) -> Result<Tx, FdbError> {
        let _ = op;
        let inner = self.create_instrumented_trx(TransactionMetrics::new())?;
        Ok(Tx { inner })
    }
}
