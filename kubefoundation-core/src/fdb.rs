mod error;
mod tx;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use error::retry_reason_from_fdb;
use foundationdb::api::NetworkAutoStop;
pub(crate) use foundationdb::options::{MutationType, StreamingMode};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, KeySelector, RangeOption};
use futures::future::BoxFuture;
use tokio::time::{Instant as TokioInstant, timeout_at};
pub(crate) use tx::Tx;
use tx::{TxGuard, apply_tx_timeout};

use crate::Error;
use crate::metrics::{RetryReason, TxOp, record_tx_retry};
use crate::rev::CommitVersion;

pub(crate) const SINGLE_OP_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const BATCH_OP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxBudget {
    SinglePoint,
    Deadline(TokioInstant),
}

impl TxBudget {
    pub(crate) fn batch_op() -> Self {
        Self::Deadline(TokioInstant::now() + BATCH_OP_TIMEOUT)
    }

    fn deadline(self) -> TokioInstant {
        match self {
            TxBudget::SinglePoint => TokioInstant::now() + SINGLE_OP_TIMEOUT,
            TxBudget::Deadline(deadline) => deadline,
        }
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

pub(crate) struct WriteResult<T> {
    pub(crate) value: T,
    pub(crate) committed_version: Option<i64>,
}

pub(crate) enum StampedResult<T> {
    Done(T),
    Committed { value: T, commit: CommitVersion },
}

pub(crate) trait CommitHook<T> {
    fn on_before_commit(&mut self, value: &T);
    fn on_not_committed(&mut self);
}

pub(crate) struct NoopHook;

impl<T> CommitHook<T> for NoopHook {
    fn on_before_commit(&mut self, _value: &T) {}

    fn on_not_committed(&mut self) {}
}

enum CommitMode {
    Plain,
    Stamped,
}

struct WriteSpec {
    op: TxOp,
    policy: WritePolicy,
    mode: CommitMode,
    budget: TxBudget,
}

enum CommitOutput<T> {
    Done(T),
    Plain { value: T, committed_version: i64 },
    Stamped { value: T, commit: CommitVersion },
}

fn check_budget(deadline: TokioInstant, guard: &mut TxGuard) -> Result<(), Error> {
    if TokioInstant::now() >= deadline {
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

async fn run_at<T>(
    deadline: TokioInstant,
    fut: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match timeout_at(deadline, fut).await {
        Ok(res) if TokioInstant::now() < deadline => res,
        _ => Err(Error::Timeout),
    }
}

async fn drive_retry(
    db: &Fdb,
    guard: &mut TxGuard,
    attempt: &mut usize,
    deadline: TokioInstant,
    reason: RetryReason,
    on_error: impl Future<Output = Result<Tx, FdbError>>,
) -> Result<Tx, Error> {
    if *attempt >= db.max_attempts || TokioInstant::now() >= deadline {
        guard.timeout();
        return Err(Error::Timeout);
    }
    record_tx_retry(guard.op(), reason);
    guard.inc_attempt();
    let Ok(on_err_res) = timeout_at(deadline, on_error).await else {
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

    fn init_tx(&self, op: TxOp, budget: TxBudget) -> Result<(Tx, TxGuard, TokioInstant), Error> {
        let mut guard = TxGuard::new(op);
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
        Ok((Tx { inner }, guard, deadline))
    }

    pub(crate) async fn read<C, T, F>(
        &self,
        op: TxOp,
        budget: TxBudget,
        ctx: &C,
        mut f: F,
    ) -> Result<T, Error>
    where
        C: Sync + ?Sized,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<T, Error>>,
    {
        let (mut tx, mut guard, deadline) = self.init_tx(op, budget)?;
        let mut attempt = 1usize;
        loop {
            match run_at(deadline, f(&tx, ctx)).await {
                Ok(value) => {
                    check_budget(deadline, &mut guard)?;
                    guard.ok();
                    return Ok(value);
                }
                Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                    let reason = retry_reason_from_fdb(&fdb_err);
                    tx = drive_retry(
                        self,
                        &mut guard,
                        &mut attempt,
                        deadline,
                        reason,
                        tx.on_error(fdb_err),
                    )
                    .await?;
                }
                Err(error) => {
                    guard.fail(&error);
                    return Err(error);
                }
            }
        }
    }

    pub(crate) async fn write<C, T, F>(
        &self,
        op: TxOp,
        policy: WritePolicy,
        budget: TxBudget,
        ctx: &C,
        f: F,
    ) -> Result<WriteResult<T>, Error>
    where
        C: Sync + ?Sized,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        let mut hook = NoopHook;
        match self
            .write_inner(
                WriteSpec {
                    op,
                    policy,
                    mode: CommitMode::Plain,
                    budget,
                },
                ctx,
                &mut hook,
                f,
            )
            .await?
        {
            CommitOutput::Done(value) => Ok(WriteResult {
                value,
                committed_version: None,
            }),
            CommitOutput::Plain {
                value,
                committed_version,
            } => Ok(WriteResult {
                value,
                committed_version: Some(committed_version),
            }),
            CommitOutput::Stamped { .. } => unreachable!("plain write cannot return stamp"),
        }
    }

    pub(crate) async fn write_stamped<C, T, H, F>(
        &self,
        op: TxOp,
        budget: TxBudget,
        ctx: &C,
        hook: &mut H,
        f: F,
    ) -> Result<StampedResult<T>, Error>
    where
        C: Sync + ?Sized,
        H: CommitHook<T>,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        match self
            .write_inner(
                WriteSpec {
                    op,
                    policy: WritePolicy::AtMostOnce,
                    mode: CommitMode::Stamped,
                    budget,
                },
                ctx,
                hook,
                f,
            )
            .await?
        {
            CommitOutput::Done(value) => Ok(StampedResult::Done(value)),
            CommitOutput::Stamped { value, commit } => {
                Ok(StampedResult::Committed { value, commit })
            }
            CommitOutput::Plain { .. } => unreachable!("stamped write must return stamp"),
        }
    }

    async fn write_inner<C, T, H, F>(
        &self,
        spec: WriteSpec,
        ctx: &C,
        hook: &mut H,
        mut f: F,
    ) -> Result<CommitOutput<T>, Error>
    where
        C: Sync + ?Sized,
        H: CommitHook<T>,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        let (mut tx, mut guard, deadline) = self.init_tx(spec.op, spec.budget)?;
        let mut attempt = 1usize;
        loop {
            let value = match run_at(deadline, f(&tx, ctx)).await {
                Ok(WriteStep::Done(value)) => {
                    check_budget(deadline, &mut guard)?;
                    guard.ok();
                    return Ok(CommitOutput::Done(value));
                }
                Ok(WriteStep::Commit(value)) => {
                    check_budget(deadline, &mut guard)?;
                    value
                }
                Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                    let reason = retry_reason_from_fdb(&fdb_err);
                    tx = drive_retry(
                        self,
                        &mut guard,
                        &mut attempt,
                        deadline,
                        reason,
                        tx.on_error(fdb_err),
                    )
                    .await?;
                    continue;
                }
                Err(error) => {
                    guard.fail(&error);
                    return Err(error);
                }
            };

            let Ok((commit_res, versionstamp)) = timeout_at(deadline, async {
                if guard.tracks_approx_size()
                    && let Ok(size) = tx.get_approximate_size().await
                {
                    guard.record_approx_size(size);
                }
                let versionstamp =
                    matches!(spec.mode, CommitMode::Stamped).then(|| tx.get_versionstamp());
                hook.on_before_commit(&value);
                let commit_res = tx.commit().await;
                (commit_res, versionstamp)
            })
            .await
            else {
                guard.timeout();
                return Err(Error::Timeout);
            };

            match commit_res {
                Ok(committed) => match versionstamp {
                    Some(vs) => match timeout_at(deadline, vs).await {
                        Ok(Ok(stamp)) => {
                            let vs10: [u8; 10] = stamp
                                .as_ref()
                                .try_into()
                                .expect("committed versionstamp must contain 10 bytes");
                            check_budget(deadline, &mut guard)?;
                            guard.ok();
                            return Ok(CommitOutput::Stamped {
                                value,
                                commit: CommitVersion::from_vs10(&vs10),
                            });
                        }
                        Ok(Err(_)) | Err(_) => {
                            guard.timeout();
                            return Err(Error::Timeout);
                        }
                    },
                    None => {
                        let committed_version = match committed.committed_version() {
                            Ok(cv) => cv,
                            Err(err) => {
                                guard.fail(&err);
                                return Err(err);
                            }
                        };
                        check_budget(deadline, &mut guard)?;
                        guard.ok();
                        return Ok(CommitOutput::Plain {
                            value,
                            committed_version,
                        });
                    }
                },
                Err(error) => {
                    if error.is_retryable_not_committed() {
                        hook.on_not_committed();
                    }
                    let can_retry = match spec.policy {
                        WritePolicy::AtMostOnce => error.is_retryable_not_committed(),
                        WritePolicy::ReplaySafe => error.is_retryable(),
                    };
                    if !can_retry {
                        if spec.policy == WritePolicy::AtMostOnce && error.is_maybe_committed() {
                            guard.timeout();
                            return Err(Error::Timeout);
                        }
                        let err = error.into_error();
                        guard.fail(&err);
                        return Err(err);
                    }
                    let reason = retry_reason_from_fdb(&error);
                    tx = drive_retry(
                        self,
                        &mut guard,
                        &mut attempt,
                        deadline,
                        reason,
                        error.on_error(),
                    )
                    .await?;
                }
            }
        }
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, FdbError> {
        self.db.get_main_thread_busyness().await
    }

    pub(crate) async fn health_check(&self) -> Result<(), FdbError> {
        self.db.perform_no_op().await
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
