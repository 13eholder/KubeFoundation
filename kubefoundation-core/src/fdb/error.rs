use foundationdb::FdbError;

use crate::Error;
use crate::metrics::{RetryReason, TxOutcome};

pub(crate) const NOT_COMMITTED: i32 = 1020;
pub(crate) const TRANSACTION_TIMED_OUT: i32 = 1031;

pub(crate) fn not_committed_error() -> Error {
    Error::Fdb(FdbError::from_code(NOT_COMMITTED))
}

pub(super) fn outcome_from_error(error: &Error) -> TxOutcome {
    match error {
        Error::Timeout => TxOutcome::Timeout,
        Error::LeadershipLost => TxOutcome::LeadershipLost,
        Error::Fdb(fdb_err) if fdb_err.code() == NOT_COMMITTED => TxOutcome::Aborted,
        _ => TxOutcome::Error,
    }
}

pub(super) fn outcome_from_fdb(error: &FdbError) -> TxOutcome {
    match error.code() {
        TRANSACTION_TIMED_OUT => TxOutcome::Timeout,
        NOT_COMMITTED => TxOutcome::Aborted,
        _ => TxOutcome::Error,
    }
}

pub(super) fn retry_reason_from_fdb(error: &FdbError) -> RetryReason {
    if error.is_retryable_not_committed() {
        RetryReason::NotCommitted
    } else if error.is_maybe_committed() {
        RetryReason::MaybeCommitted
    } else {
        RetryReason::Retryable
    }
}
