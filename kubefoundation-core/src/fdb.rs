use std::fmt;
use std::future::Future;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Instant;

use foundationdb::api::NetworkAutoStop;
pub(crate) use foundationdb::options::{ConflictRangeType, MutationType, StreamingMode};
use foundationdb::{
    Database, Transaction, TransactionCommitError, TransactionCommitted, TransactionMetrics,
};
pub(crate) use foundationdb::{FdbError, KeySelector, RangeOption};

use crate::metrics::{RetryReason, TxOp, TxOutcome, record_tx_finish, record_tx_retry};
use crate::{Error, continue_key};

pub(crate) const NOT_COMMITTED: i32 = 1020;
pub(crate) const TRANSACTION_TIMED_OUT: i32 = 1031;

pub(crate) fn start(cluster_file: &str) -> Result<(NetworkAutoStop, Database), FdbError> {
    let network = unsafe { foundationdb::boot() };
    let database = Database::new(Some(cluster_file))?;
    Ok((network, database))
}

pub(crate) fn not_committed_error() -> Error {
    Error::Fdb(FdbError::from_code(NOT_COMMITTED))
}

pub(crate) fn outcome_from_error(error: &Error) -> TxOutcome {
    match error {
        Error::Timeout => TxOutcome::Timeout,
        Error::LeadershipLost => TxOutcome::LeadershipLost,
        Error::Fdb(fdb_err) if fdb_err.code() == NOT_COMMITTED => TxOutcome::Aborted,
        _ => TxOutcome::Error,
    }
}

fn outcome_from_fdb(error: &FdbError) -> TxOutcome {
    match error.code() {
        TRANSACTION_TIMED_OUT => TxOutcome::Timeout,
        NOT_COMMITTED => TxOutcome::Aborted,
        _ => TxOutcome::Error,
    }
}

fn retry_reason_from_fdb(error: &FdbError) -> RetryReason {
    if error.is_retryable_not_committed() {
        RetryReason::NotCommitted
    } else if error.is_maybe_committed() {
        RetryReason::MaybeCommitted
    } else {
        RetryReason::Retryable
    }
}

struct TxState {
    op: TxOp,
    metrics: TransactionMetrics,
    started: Instant,
    attempts: u32,
    approx_size_bytes: Option<i64>,
    outcome: Option<TxOutcome>,
    emitted: bool,
}

impl TxState {
    fn new(op: TxOp) -> Self {
        Self {
            op,
            metrics: TransactionMetrics::new(),
            started: Instant::now(),
            attempts: 1,
            approx_size_bytes: None,
            outcome: None,
            emitted: false,
        }
    }

    fn emit(&mut self, outcome: TxOutcome) {
        if self.emitted {
            return;
        }
        self.emitted = true;
        let report = self.metrics.get_metrics_data();
        record_tx_finish(
            self.op,
            outcome,
            self.started.elapsed(),
            self.attempts,
            &report.total,
            self.approx_size_bytes,
        );
    }
}

impl Drop for TxState {
    fn drop(&mut self) {
        if !self.emitted {
            let outcome = self.outcome.unwrap_or(TxOutcome::Error);
            self.emit(outcome);
        }
    }
}

pub(crate) struct Tx {
    inner: Transaction,
    state: Option<TxState>,
}

impl Deref for Tx {
    type Target = Transaction;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Tx {
    pub(crate) fn ok(mut self) {
        if let Some(state) = self.state.as_mut() {
            state.outcome = Some(TxOutcome::Ok);
        }
    }

    pub(crate) fn fail(mut self, error: &Error) {
        if let Some(state) = self.state.as_mut() {
            state.outcome = Some(outcome_from_error(error));
        }
    }

    pub(crate) fn timeout(mut self) {
        if let Some(state) = self.state.as_mut() {
            state.outcome = Some(TxOutcome::Timeout);
        }
    }

    pub(crate) fn add_read_conflict(&self, key: &[u8]) -> Result<(), Error> {
        self.inner
            .add_conflict_range(key, &continue_key(key), ConflictRangeType::Read)
            .map_err(Error::from)
    }

    pub(crate) fn add_write_conflict(&self, key: &[u8]) -> Result<(), Error> {
        self.inner
            .add_conflict_range(key, &continue_key(key), ConflictRangeType::Write)
            .map_err(Error::from)
    }

    pub(crate) async fn commit(mut self) -> Result<TxCommitted, TxCommitError> {
        if let Some(state) = self.state.as_mut()
            && state.op.tracks_approx_size()
            && let Ok(size) = self.inner.get_approximate_size().await
        {
            state.approx_size_bytes =
                Some(state.approx_size_bytes.map_or(size, |prev| prev.max(size)));
        }
        match self.inner.commit().await {
            Ok(inner) => {
                if let Some(state) = self.state.as_mut() {
                    state.outcome = Some(TxOutcome::Ok);
                }
                Ok(TxCommitted {
                    inner,
                    state: self.state,
                })
            }
            Err(inner) => Err(TxCommitError {
                inner,
                state: self.state,
            }),
        }
    }

    pub(crate) async fn on_error(
        mut self,
        err: FdbError,
        reason: RetryReason,
    ) -> Result<Tx, FdbError> {
        if let Some(state) = self.state.as_mut() {
            record_tx_retry(state.op, reason);
            state.attempts += 1;
        }
        match self.inner.on_error(err).await {
            Ok(inner) => Ok(Tx {
                inner,
                state: self.state,
            }),
            Err(err) => {
                if let Some(state) = self.state.as_mut() {
                    state.outcome = Some(outcome_from_fdb(&err));
                }
                Err(err)
            }
        }
    }
}

pub(crate) struct TxCommitted {
    inner: TransactionCommitted,
    state: Option<TxState>,
}

impl fmt::Debug for TxCommitted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxCommitted").finish_non_exhaustive()
    }
}

impl TxCommitted {
    pub(crate) fn reset(mut self) -> Tx {
        let inner = self.inner.reset();
        if let Some(state) = self.state.as_mut() {
            state.outcome = None;
            state.attempts += 1;
        }
        Tx {
            inner,
            state: self.state,
        }
    }

    pub(crate) fn timeout(mut self) {
        if let Some(state) = self.state.as_mut() {
            state.outcome = Some(TxOutcome::Timeout);
        }
    }
}

pub(crate) struct TxCommitError {
    inner: TransactionCommitError,
    state: Option<TxState>,
}

impl fmt::Debug for TxCommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.inner, f)
    }
}

impl Deref for TxCommitError {
    type Target = FdbError;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl TxCommitError {
    pub(crate) async fn on_error(mut self) -> Result<Tx, FdbError> {
        if let Some(state) = self.state.as_mut() {
            record_tx_retry(state.op, retry_reason_from_fdb(&self.inner));
            state.attempts += 1;
        }
        match self.inner.on_error().await {
            Ok(inner) => Ok(Tx {
                inner,
                state: self.state,
            }),
            Err(err) => {
                if let Some(state) = self.state.as_mut() {
                    state.outcome = Some(outcome_from_fdb(&err));
                }
                Err(err)
            }
        }
    }

    pub(crate) fn timeout(mut self) {
        if let Some(state) = self.state.as_mut() {
            state.outcome = Some(TxOutcome::Timeout);
        }
    }

    pub(crate) fn into_error(mut self) -> Error {
        let err = Error::from(FdbError::from(self.inner));
        if let Some(state) = self.state.as_mut() {
            state.outcome = Some(outcome_from_error(&err));
        }
        err
    }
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

    pub(crate) fn tx(&self, op: TxOp) -> Result<Tx, FdbError> {
        let state = TxState::new(op);
        let inner = self.create_instrumented_trx(state.metrics.clone())?;
        Ok(Tx {
            inner,
            state: Some(state),
        })
    }

    pub(crate) fn reopen_committed(&self, mut committed: TxCommitted) -> Result<Tx, FdbError> {
        let inner = match committed.state.as_mut() {
            Some(state) => {
                state.outcome = None;
                state.attempts += 1;
                self.create_instrumented_trx(state.metrics.clone())?
            }
            None => self.db.create_trx()?,
        };
        Ok(Tx {
            inner,
            state: committed.state,
        })
    }

    pub(crate) async fn read<T, Fut>(
        &self,
        op: TxOp,
        mut f: impl FnMut(Tx) -> Fut,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
    {
        let mut state = TxState::new(op);
        for attempts in 1..=self.max_attempts {
            let inner = match self.create_instrumented_trx(state.metrics.clone()) {
                Ok(inner) => inner,
                Err(err) => {
                    let error = Error::from(err);
                    state.outcome = Some(outcome_from_error(&error));
                    return Err(error);
                }
            };
            let tx = Tx { inner, state: None };
            match f(tx).await {
                Ok(value) => {
                    state.outcome = Some(TxOutcome::Ok);
                    return Ok(value);
                }
                Err(Error::Fdb(e)) if e.is_retryable() && attempts < self.max_attempts => {
                    record_tx_retry(op, retry_reason_from_fdb(&e));
                    state.attempts += 1;
                }
                Err(error) => {
                    state.outcome = Some(outcome_from_error(&error));
                    return Err(error);
                }
            }
        }
        unreachable!()
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, FdbError> {
        self.db.get_main_thread_busyness().await
    }

    pub(crate) async fn health_check(&self) -> Result<(), FdbError> {
        self.db.perform_no_op().await
    }
}
