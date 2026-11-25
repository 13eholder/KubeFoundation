mod error;
mod tx;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

pub(crate) use error::{not_committed_error, retry_reason_from_fdb};
use foundationdb::api::NetworkAutoStop;
pub(crate) use foundationdb::options::{MutationType, StreamingMode};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, KeySelector, RangeOption};
use tokio::time::{Instant as TokioInstant, timeout_at};
use tx::apply_tx_timeout;
pub(crate) use tx::{Tx, TxGuard};

use crate::Error;
use crate::metrics::{TxOp, record_tx_retry};
use crate::rev::CommitVersion;

pub(crate) const SINGLE_OP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxBudget {
    SinglePoint,
    Deadline(TokioInstant),
    Unbounded,
}

impl TxBudget {
    fn deadline(self) -> Option<TokioInstant> {
        match self {
            TxBudget::SinglePoint => Some(TokioInstant::now() + SINGLE_OP_TIMEOUT),
            TxBudget::Deadline(deadline) => Some(deadline),
            TxBudget::Unbounded => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WritePolicy {
    AtMostOnce,
    Idempotent,
}

pub(crate) enum WriteStep<T> {
    Commit(T),
    Done(T),
}

pub(crate) fn is_expired(deadline: Option<TokioInstant>) -> bool {
    deadline.is_some_and(|d| TokioInstant::now() >= d)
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

pub(crate) struct WriteTx<'a> {
    db: &'a Fdb,
    tx: Option<Tx>,
    guard: TxGuard,
    attempt: usize,
    deadline: Option<TokioInstant>,
}

impl WriteTx<'_> {
    pub(crate) fn tx(&self) -> &Tx {
        self.tx.as_ref().expect("write transaction missing")
    }

    pub(crate) fn deadline(&self) -> Option<TokioInstant> {
        self.deadline
    }

    pub(crate) async fn step<T>(
        &mut self,
        result: Result<WriteStep<T>, Error>,
    ) -> Result<Option<T>, Error> {
        self.step_with(WritePolicy::Idempotent, false, result)
            .await
            .map(|opt| opt.map(|(value, _)| value))
    }

    pub(crate) async fn step_with<T>(
        &mut self,
        policy: WritePolicy,
        fetch_versionstamp: bool,
        result: Result<WriteStep<T>, Error>,
    ) -> Result<Option<(T, Option<CommitVersion>)>, Error> {
        self.step_with_tracked(policy, fetch_versionstamp, result, |_| {})
            .await
            .map(|opt| opt.map(|(value, commit, _)| (value, commit)))
    }

    pub(crate) async fn step_with_tracked<T>(
        &mut self,
        policy: WritePolicy,
        fetch_versionstamp: bool,
        result: Result<WriteStep<T>, Error>,
        mut on_in_commit: impl FnMut(bool),
    ) -> Result<Option<(T, Option<CommitVersion>, i64)>, Error> {
        let tx = self.tx.take().expect("write transaction missing");
        let value = match result {
            Ok(WriteStep::Done(value)) => {
                if is_expired(self.deadline) {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                }
                self.guard.ok();
                return Ok(Some((value, None, 0)));
            }
            Ok(WriteStep::Commit(value)) => {
                if is_expired(self.deadline) {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                }
                value
            }
            Err(error) => {
                self.retry_prepare(tx, error).await?;
                return Ok(None);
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
                let committed_version = committed.committed_version()?;
                let commit = match versionstamp {
                    Some(vs) => match timeout_opt(self.deadline, vs).await {
                        Some(Ok(stamp)) => {
                            let vs10: [u8; 10] = stamp
                                .as_ref()
                                .try_into()
                                .expect("committed versionstamp must contain 10 bytes");
                            Some(CommitVersion::from_vs10(&vs10))
                        }
                        Some(Err(_)) | None => match policy {
                            WritePolicy::AtMostOnce => {
                                self.guard.timeout();
                                return Err(Error::Timeout);
                            }
                            WritePolicy::Idempotent => None,
                        },
                    },
                    None => None,
                };
                if is_expired(self.deadline) {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                }
                self.guard.ok();
                Ok(Some((value, commit, committed_version)))
            }
            Err(error) => {
                if error.is_retryable_not_committed() {
                    on_in_commit(false);
                }
                let can_retry = match policy {
                    WritePolicy::AtMostOnce => error.is_retryable_not_committed(),
                    WritePolicy::Idempotent => error.is_retryable(),
                };
                if !can_retry {
                    if policy == WritePolicy::AtMostOnce && error.is_maybe_committed() {
                        self.guard.timeout();
                        return Err(Error::Timeout);
                    }
                    let err = error.into_error();
                    self.guard.fail(&err);
                    return Err(err);
                }
                if self.attempt >= self.db.max_attempts || is_expired(self.deadline) {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                }
                record_tx_retry(self.guard.op(), retry_reason_from_fdb(&error));
                self.guard.inc_attempt();
                let Some(on_err_res) = timeout_opt(self.deadline, error.on_error()).await else {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                };
                let next = match on_err_res {
                    Ok(next) => next,
                    Err(err) => {
                        let error = Error::from(err);
                        self.guard.fail(&error);
                        return Err(error);
                    }
                };
                if is_expired(self.deadline) {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                }
                self.attempt += 1;
                self.tx = Some(next);
                Ok(None)
            }
        }
    }

    async fn retry_prepare(&mut self, tx: Tx, error: Error) -> Result<(), Error> {
        match error {
            Error::Fdb(fdb_err) if fdb_err.is_retryable() => {
                if self.attempt >= self.db.max_attempts || is_expired(self.deadline) {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                }
                record_tx_retry(self.guard.op(), retry_reason_from_fdb(&fdb_err));
                self.guard.inc_attempt();
                let Some(on_err_res) = timeout_opt(self.deadline, tx.on_error(fdb_err)).await
                else {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                };
                let next = match on_err_res {
                    Ok(next) => next,
                    Err(err) => {
                        let error = Error::from(err);
                        self.guard.fail(&error);
                        return Err(error);
                    }
                };
                if is_expired(self.deadline) {
                    self.guard.timeout();
                    return Err(Error::Timeout);
                }
                self.attempt += 1;
                self.tx = Some(next);
                Ok(())
            }
            error => {
                self.guard.fail(&error);
                Err(error)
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

    pub(crate) fn max_attempts(&self) -> usize {
        self.max_attempts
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

    pub(crate) fn begin_tx(&self, op: TxOp) -> Result<(Tx, TxGuard), FdbError> {
        let guard = TxGuard::new(op);
        let inner = self.create_instrumented_trx(guard.metrics())?;
        Ok((Tx { inner }, guard))
    }

    pub(crate) fn recreate_tx(&self, guard: &TxGuard) -> Result<Tx, FdbError> {
        let inner = self.create_instrumented_trx(guard.metrics())?;
        Ok(Tx { inner })
    }

    pub(crate) async fn read<T, Fut>(
        &self,
        op: TxOp,
        budget: TxBudget,
        f: impl FnMut(Tx) -> Fut,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
    {
        self.read_at(op, budget.deadline(), f).await
    }

    async fn read_at<T, Fut>(
        &self,
        op: TxOp,
        deadline: Option<TokioInstant>,
        mut f: impl FnMut(Tx) -> Fut,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
    {
        let mut guard = TxGuard::new(op);
        for attempt in 1..=self.max_attempts {
            let inner = match self.create_instrumented_trx(guard.metrics()) {
                Ok(inner) => inner,
                Err(err) => {
                    let error = Error::from(err);
                    guard.fail(&error);
                    return Err(error);
                }
            };
            if let Err(error) = apply_tx_timeout(&inner, deadline) {
                guard.fail(&error);
                return Err(error);
            }
            let tx = Tx { inner };
            let Some(outcome) = timeout_opt(deadline, f(tx)).await else {
                guard.timeout();
                return Err(Error::Timeout);
            };
            match outcome {
                Ok(value) => {
                    if is_expired(deadline) {
                        guard.timeout();
                        return Err(Error::Timeout);
                    }
                    guard.ok();
                    return Ok(value);
                }
                Err(Error::Fdb(e)) if e.is_retryable() && attempt < self.max_attempts => {
                    if is_expired(deadline) {
                        guard.timeout();
                        return Err(Error::Timeout);
                    }
                    record_tx_retry(op, retry_reason_from_fdb(&e));
                    guard.inc_attempt();
                }
                Err(error) => {
                    guard.fail(&error);
                    return Err(error);
                }
            }
        }
        unreachable!()
    }

    pub(crate) fn write_tx(&self, op: TxOp, budget: TxBudget) -> Result<WriteTx<'_>, Error> {
        self.write_tx_at(op, budget.deadline())
    }

    fn write_tx_at(&self, op: TxOp, deadline: Option<TokioInstant>) -> Result<WriteTx<'_>, Error> {
        let mut guard = TxGuard::new(op);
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
        Ok(WriteTx {
            db: self,
            tx: Some(Tx { inner }),
            guard,
            attempt: 1,
            deadline,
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
impl Fdb {
    pub(crate) fn tx(&self, op: TxOp) -> Result<Tx, FdbError> {
        let _ = op;
        let inner = self.create_instrumented_trx(TransactionMetrics::new())?;
        Ok(Tx { inner })
    }

    pub(crate) async fn read_at_for_test<T, Fut>(
        &self,
        op: TxOp,
        deadline: TokioInstant,
        f: impl FnMut(Tx) -> Fut,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
    {
        self.read_at(op, Some(deadline), f).await
    }

    pub(crate) fn write_tx_at_for_test(
        &self,
        op: TxOp,
        deadline: TokioInstant,
    ) -> Result<WriteTx<'_>, Error> {
        self.write_tx_at(op, Some(deadline))
    }

    pub(crate) fn write_tx_guard_for_test<'a>(&self, writer: &'a WriteTx<'_>) -> &'a TxGuard {
        &writer.guard
    }
}
