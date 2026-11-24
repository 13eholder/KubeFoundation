use foundationdb::FdbError;

use crate::Error;
use crate::error::NOT_COMMITTED;
use crate::metrics::{RetryReason, TxOutcome};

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

pub(crate) fn retry_reason_from_fdb(error: &FdbError) -> RetryReason {
    if error.is_retryable_not_committed() {
        RetryReason::NotCommitted
    } else if error.is_maybe_committed() {
        RetryReason::MaybeCommitted
    } else {
        RetryReason::Retryable
    }
}
