use std::fmt;
use std::ops::Deref;
use std::time::Instant;

use foundationdb::options::ConflictRangeType;
use foundationdb::{
    FdbError, Transaction, TransactionCommitError, TransactionCommitted, TransactionMetrics,
};

use super::error::{outcome_from_error, outcome_from_fdb, retry_reason_from_fdb};
use crate::Error;
use crate::metrics::{RetryReason, TxOp, TxOutcome, record_tx_finish, record_tx_retry};
use crate::util::continue_key;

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
    pub(super) inner: Transaction,
    pub(super) state: Option<TxState>,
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

    pub(super) fn timeout(mut self) {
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
    pub(super) state: Option<TxState>,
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

    pub(super) fn timeout(mut self) {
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

    pub(super) fn timeout(mut self) {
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
