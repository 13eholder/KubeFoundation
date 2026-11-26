use std::fmt;
use std::ops::Deref;
use std::time::Instant;

use foundationdb::options::{ConflictRangeType, TransactionOption};
use foundationdb::{
    FdbError, Transaction, TransactionCommitError, TransactionCommitted, TransactionMetrics,
};
use tokio::time::Instant as TokioInstant;

use super::error::outcome_from_error;
use crate::Error;
use crate::metrics::{TxOp, TxOutcome, record_tx_finish};
use crate::util::continue_key;

pub(crate) struct TxCounters {
    pub(crate) bytes_read: u64,
    pub(crate) bytes_written: u64,
    pub(crate) call_get: u64,
    pub(crate) call_set: u64,
    pub(crate) call_clear: u64,
    pub(crate) call_clear_range: u64,
    pub(crate) call_atomic_op: u64,
}

pub(super) struct TxState {
    pub(super) op: TxOp,
    pub(super) metrics: TransactionMetrics,
    started: Instant,
    pub(super) attempts: u32,
    approx_size_bytes: Option<i64>,
    pub(super) outcome: Option<TxOutcome>,
    emitted: bool,
}

impl TxState {
    pub(super) fn new(op: TxOp) -> Self {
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
        let total = &report.total;
        let counters = TxCounters {
            bytes_read: total.bytes_read,
            bytes_written: total.bytes_written,
            call_get: total.call_get,
            call_set: total.call_set,
            call_clear: total.call_clear,
            call_clear_range: total.call_clear_range,
            call_atomic_op: total.call_atomic_op,
        };
        record_tx_finish(
            self.op,
            outcome,
            self.started.elapsed(),
            self.attempts,
            &counters,
            self.approx_size_bytes,
        );
    }
}

impl Drop for TxState {
    fn drop(&mut self) {
        if !self.emitted {
            let outcome = self.outcome.unwrap_or(TxOutcome::Cancelled);
            self.emit(outcome);
        }
    }
}

pub(crate) struct TxGuard(TxState);

impl TxGuard {
    pub(crate) fn new(op: TxOp) -> Self {
        Self(TxState::new(op))
    }

    pub(crate) fn op(&self) -> TxOp {
        self.0.op
    }

    pub(crate) fn metrics(&self) -> TransactionMetrics {
        self.0.metrics.clone()
    }

    pub(crate) fn inc_attempt(&mut self) {
        self.0.attempts += 1;
    }

    pub(crate) fn tracks_approx_size(&self) -> bool {
        self.0.op.tracks_approx_size()
    }

    pub(crate) fn record_approx_size(&mut self, size: i64) {
        self.0.approx_size_bytes =
            Some(self.0.approx_size_bytes.map_or(size, |prev| prev.max(size)));
    }

    pub(crate) fn ok(&mut self) {
        self.0.outcome = Some(TxOutcome::Ok);
    }

    pub(crate) fn fail(&mut self, error: &Error) {
        self.0.outcome = Some(outcome_from_error(error));
    }

    pub(crate) fn timeout(&mut self) {
        self.0.outcome = Some(TxOutcome::Timeout);
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl TxGuard {
    pub(crate) fn outcome(&self) -> Option<TxOutcome> {
        self.0.outcome
    }
}

pub(super) fn apply_tx_timeout(
    tx: &Transaction,
    deadline: Option<TokioInstant>,
) -> Result<(), Error> {
    let Some(deadline) = deadline else {
        return Ok(());
    };
    let remaining = deadline.saturating_duration_since(TokioInstant::now());
    if remaining.is_zero() {
        return Err(Error::Timeout);
    }
    let ms = i32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
    tx.set_option(TransactionOption::Timeout(ms))
        .map_err(Error::from)
}

pub(crate) struct Tx {
    pub(super) inner: Transaction,
}

impl Deref for Tx {
    type Target = Transaction;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Tx {
    pub(crate) fn set_timeout(&self, deadline: Option<TokioInstant>) -> Result<(), Error> {
        apply_tx_timeout(&self.inner, deadline)
    }

    pub(crate) fn add_write_conflict(&self, key: &[u8]) -> Result<(), Error> {
        self.inner
            .add_conflict_range(key, &continue_key(key), ConflictRangeType::Write)
            .map_err(Error::from)
    }

    pub(crate) async fn commit(self) -> Result<TxCommitted, TxCommitError> {
        self.inner
            .commit()
            .await
            .map(|inner| TxCommitted { inner })
            .map_err(|inner| TxCommitError { inner })
    }

    pub(crate) async fn on_error(self, err: FdbError) -> Result<Tx, FdbError> {
        self.inner.on_error(err).await.map(|inner| Tx { inner })
    }
}

pub(crate) struct TxCommitted {
    inner: TransactionCommitted,
}

impl TxCommitted {
    pub(crate) fn committed_version(&self) -> Result<i64, Error> {
        self.inner.committed_version().map_err(Error::from)
    }
}

impl fmt::Debug for TxCommitted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxCommitted").finish_non_exhaustive()
    }
}

pub(crate) struct TxCommitError {
    inner: TransactionCommitError,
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
    pub(crate) async fn on_error(self) -> Result<Tx, FdbError> {
        self.inner.on_error().await.map(|inner| Tx { inner })
    }

    pub(crate) fn into_error(self) -> Error {
        Error::from(FdbError::from(self.inner))
    }
}
