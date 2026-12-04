mod error;
mod tx;

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use error::retry_reason_from_fdb;
use foundationdb::api::NetworkAutoStop;
pub(crate) use foundationdb::future::FdbValues;
pub(crate) use foundationdb::options::{MutationType, StreamingMode, TransactionOption};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, RangeOption};
use futures::future::BoxFuture;
use tokio::time::{Instant as TokioInstant, timeout_at};
pub(crate) use tx::Tx;
use tx::{TxGuard, apply_tx_timeout};

use crate::Error;
use crate::metrics::{RetryReason, TxOp, record_tx_phase, record_tx_retry};
use crate::rev::CommitVersion;

pub(crate) const SINGLE_OP_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const BATCH_OP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxBudget {
    Op,
    Deadline(TokioInstant),
}

impl TxBudget {
    pub(crate) fn batch_op() -> Self {
        Self::Deadline(TokioInstant::now() + BATCH_OP_TIMEOUT)
    }

    fn deadline(self) -> TokioInstant {
        match self {
            TxBudget::Op => TokioInstant::now() + SINGLE_OP_TIMEOUT,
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

pub(crate) enum StampedWrite<T> {
    Done(T),
    Committed { value: T, commit: CommitVersion },
}

pub(crate) trait CommitHook<T> {
    fn on_before_commit(&mut self, value: &T);
    fn on_not_committed(&mut self);
}

struct NoopHook;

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

fn check_budget(deadline: TokioInstant, guard: &mut TxGuard) -> Result<(), Error> {
    if TokioInstant::now() >= deadline {
        guard.fail(&Error::Timeout);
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
    deadline: TokioInstant,
    reason: RetryReason,
    on_error: impl Future<Output = Result<Tx, FdbError>>,
) -> Result<Tx, Error> {
    if guard.attempts() as usize >= db.max_attempts || TokioInstant::now() >= deadline {
        guard.fail(&Error::Timeout);
        return Err(Error::Timeout);
    }
    record_tx_retry(guard.op(), reason);
    guard.inc_attempt();
    let Ok(on_err_res) = timeout_at(deadline, on_error).await else {
        guard.fail(&Error::Timeout);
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
    Ok(next)
}

pub(crate) fn start(cluster_file: &str) -> Result<(Arc<NetworkAutoStop>, Database), FdbError> {
    static NET: OnceLock<Arc<NetworkAutoStop>> = OnceLock::new();
    let network = NET
        .get_or_init(|| Arc::new(unsafe { foundationdb::boot() }))
        .clone();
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
        loop {
            let exec_started = Instant::now();
            let res = run_at(deadline, f(&tx, ctx)).await;
            record_tx_phase(op, "exec", exec_started.elapsed());
            match res {
                Ok(value) => {
                    guard.ok();
                    return Ok(value);
                }
                Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                    let reason = retry_reason_from_fdb(&fdb_err);
                    tx = drive_retry(self, &mut guard, deadline, reason, tx.on_error(fdb_err))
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
    ) -> Result<T, Error>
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
            StampedWrite::Done(value) | StampedWrite::Committed { value, .. } => Ok(value),
        }
    }

    pub(crate) async fn write_stamped<C, T, F>(
        &self,
        op: TxOp,
        policy: WritePolicy,
        budget: TxBudget,
        ctx: &C,
        f: F,
    ) -> Result<StampedWrite<T>, Error>
    where
        C: Sync + ?Sized,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        let mut hook = NoopHook;
        self.write_stamped_with_hook(op, policy, budget, ctx, &mut hook, f)
            .await
    }

    pub(crate) async fn write_stamped_with_hook<C, T, H, F>(
        &self,
        op: TxOp,
        policy: WritePolicy,
        budget: TxBudget,
        ctx: &C,
        hook: &mut H,
        f: F,
    ) -> Result<StampedWrite<T>, Error>
    where
        C: Sync + ?Sized,
        H: CommitHook<T>,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        self.write_inner(
            WriteSpec {
                op,
                policy,
                mode: CommitMode::Stamped,
                budget,
            },
            ctx,
            hook,
            f,
        )
        .await
    }

    async fn write_inner<C, T, H, F>(
        &self,
        spec: WriteSpec,
        ctx: &C,
        hook: &mut H,
        mut f: F,
    ) -> Result<StampedWrite<T>, Error>
    where
        C: Sync + ?Sized,
        H: CommitHook<T>,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        let (mut tx, mut guard, deadline) = self.init_tx(spec.op, spec.budget)?;

        loop {
            let exec_started = Instant::now();
            let step_res = run_at(deadline, f(&tx, ctx)).await;
            record_tx_phase(spec.op, "exec", exec_started.elapsed());
            let value = match step_res {
                Ok(WriteStep::Done(value)) => {
                    guard.ok();
                    return Ok(StampedWrite::Done(value));
                }
                Ok(WriteStep::Commit(value)) => value,
                Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                    let reason = retry_reason_from_fdb(&fdb_err);
                    tx = drive_retry(self, &mut guard, deadline, reason, tx.on_error(fdb_err))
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
                let commit_started = Instant::now();
                let commit_res = tx.commit().await;
                record_tx_phase(spec.op, "commit", commit_started.elapsed());
                (commit_res, versionstamp)
            })
            .await
            else {
                guard.fail(&Error::Timeout);
                return Err(Error::Timeout);
            };

            match commit_res {
                Ok(_committed) => match versionstamp {
                    Some(vs) => match timeout_at(deadline, vs).await {
                        Ok(Ok(stamp)) => {
                            let vs10: [u8; 10] = stamp
                                .as_ref()
                                .try_into()
                                .expect("committed versionstamp must contain 10 bytes");
                            guard.ok();
                            return Ok(StampedWrite::Committed {
                                value,
                                commit: CommitVersion::from_vs10(&vs10),
                            });
                        }
                        Ok(Err(_)) | Err(_) => {
                            guard.fail(&Error::Timeout);
                            return Err(Error::Timeout);
                        }
                    },
                    None => {
                        guard.ok();
                        return Ok(StampedWrite::Done(value));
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
                            guard.fail(&Error::Timeout);
                            return Err(Error::Timeout);
                        }
                        let err = error.into_error();
                        guard.fail(&err);
                        return Err(err);
                    }
                    let reason = retry_reason_from_fdb(&error);
                    tx = drive_retry(self, &mut guard, deadline, reason, error.on_error()).await?;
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
