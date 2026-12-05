use std::fmt;
use std::ops::Deref;

use foundationdb::options::{ConflictRangeType, TransactionOption};
use foundationdb::{
    FdbError, Transaction, TransactionCommitError, TransactionCommitted, TransactionMetrics,
};
use tokio::time::Instant;

use super::error::outcome_from_error;
use crate::Error;
use crate::metrics::{TxCounters, TxOp, TxOutcome, record_fdb_grv, record_tx_finish};
use crate::util::continue_key;

pub(super) struct TxGuard {
    op: TxOp,
    metrics: TransactionMetrics,
    started: Instant,
    attempts: u32,
    approx_size_bytes: Option<i64>,
    outcome: Option<TxOutcome>,
    emitted: bool,
}

impl TxGuard {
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

    pub(super) fn op(&self) -> TxOp {
        self.op
    }

    pub(super) fn metrics(&self) -> TransactionMetrics {
        self.metrics.clone()
    }

    pub(super) fn attempts(&self) -> u32 {
        self.attempts
    }

    pub(super) fn inc_attempt(&mut self) {
        self.attempts += 1;
    }

    pub(super) fn tracks_approx_size(&self) -> bool {
        self.op.tracks_approx_size()
    }

    pub(super) fn record_approx_size(&mut self, size: i64) {
        self.approx_size_bytes = Some(self.approx_size_bytes.map_or(size, |prev| prev.max(size)));
    }

    pub(super) fn ok(&mut self) {
        self.outcome = Some(TxOutcome::Ok);
    }

    pub(super) fn fail(&mut self, error: &Error) {
        self.outcome = Some(outcome_from_error(error));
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
            keys_values_fetched: total.keys_values_fetched,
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

impl Drop for TxGuard {
    fn drop(&mut self) {
        if !self.emitted {
            let outcome = self.outcome.unwrap_or(TxOutcome::Cancelled);
            self.emit(outcome);
        }
    }
}

pub(super) fn apply_tx_timeout(tx: &Transaction, deadline: Instant) -> Result<(), Error> {
    let remaining = deadline.saturating_duration_since(Instant::now());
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
    pub(crate) async fn get_read_version(&self) -> Result<i64, FdbError> {
        let started = Instant::now();
        let res = self.inner.get_read_version().await;
        record_fdb_grv(started.elapsed());
        res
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

    pub(crate) fn add_write_conflict_range(&self, begin: &[u8], end: &[u8]) -> Result<(), Error> {
        self.inner
            .add_conflict_range(begin, end, ConflictRangeType::Write)
            .map_err(Error::from)
    }

    pub(crate) async fn commit(self) -> Result<TxCommitted, TxCommitError> {
        self.inner
            .commit()
            .await
            .map(|inner| TxCommitted { _inner: inner })
            .map_err(|inner| TxCommitError { inner })
    }

    pub(crate) async fn on_error(self, err: FdbError) -> Result<Tx, FdbError> {
        self.inner.on_error(err).await.map(|inner| Tx { inner })
    }
}

pub(crate) struct TxCommitted {
    _inner: TransactionCommitted,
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
