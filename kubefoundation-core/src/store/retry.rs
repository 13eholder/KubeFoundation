use crate::Error;
use crate::fdb::{Tx, TxCommitError};
use crate::metrics::RetryReason;

pub(super) async fn retry_write(
    tx: Tx,
    error: Error,
    attempt: usize,
    max_attempts: usize,
    reason: RetryReason,
) -> Result<Tx, Error> {
    match error {
        Error::Fdb(error) if error.is_retryable() => {
            if attempt == max_attempts {
                tx.timeout();
                return Err(Error::Timeout);
            }
            Ok(tx.on_error(error, reason).await?)
        }
        error => {
            tx.fail(&error);
            Err(error)
        }
    }
}

pub(super) async fn retry_commit(
    error: TxCommitError,
    attempt: usize,
    max_attempts: usize,
) -> Result<Tx, Error> {
    if !error.is_retryable() {
        return Err(error.into_error());
    }
    if attempt == max_attempts {
        error.timeout();
        return Err(Error::Timeout);
    }
    Ok(error.on_error().await?)
}

pub(super) async fn retry_recovery(tx: Tx, error: Error) -> Result<Tx, Error> {
    match error {
        Error::Fdb(error) => Ok(tx.on_error(error, RetryReason::Retryable).await?),
        error => {
            tx.fail(&error);
            Err(error)
        }
    }
}
