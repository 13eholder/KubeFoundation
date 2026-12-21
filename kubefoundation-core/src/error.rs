// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Domain error model aligned with etcd v3.6.5 error messages.
//!
//! FoundationDB `TRANSACTION_TIMED_OUT` (`1031`) is normalized into [`Error::Timeout`]
//! via `From<FdbError>`; gRPC `tonic::Status` mapping lives in `service`.

use crate::util::fnv1a32;

pub(crate) const NOT_COMMITTED: i32 = 1020;
pub(crate) const TRANSACTION_TIMED_OUT: i32 = 1031;

/// Core domain error returned across storage, scheduling, election, and config layers.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("etcdserver: mvcc: required revision has been compacted")]
    Compacted,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
    #[error("etcdserver: request timed out")]
    Timeout,
    #[error("etcdserver: leader changed")]
    LeadershipLost,
    #[error("etcdserver: requested lease not found")]
    LeaseNotFound,
    #[error("etcdserver: too large lease TTL")]
    LeaseTtlTooLarge,
    #[error("etcdserver: request is too large")]
    RequestTooLarge,
    #[error("etcdserver: unsupported request: {0}")]
    Unsupported(&'static str),
    #[error("etcdserver: invalid request: {0}")]
    Invalid(&'static str),
    #[error("etcdserver: invalid config: {0}")]
    Config(String),
    #[error("etcdserver: data loss or corruption detected: {0}")]
    DataLoss(String),
    #[error("etcdserver: internal error: {0}")]
    Internal(String),
    #[error(transparent)]
    Fdb(foundationdb::FdbError),
}

impl Error {
    /// Builds a redacted [`Error::DataLoss`] containing only the 8-hex [`fnv1a32`] digest of `key`.
    pub(crate) fn data_loss(context: &str, key: &[u8]) -> Self {
        Error::DataLoss(format!("{context}: key digest {:08x}", fnv1a32(key)))
    }

    /// Returns `true` when background loops should retry after backoff (`Timeout` or retryable FDB error).
    pub(crate) fn is_transient(&self) -> bool {
        matches!(self, Error::Timeout)
            || matches!(self, Error::Fdb(fdb_err) if fdb_err.is_retryable())
    }
}

impl From<foundationdb::FdbError> for Error {
    fn from(e: foundationdb::FdbError) -> Self {
        match e.code() {
            TRANSACTION_TIMED_OUT => Error::Timeout,
            _ => Error::Fdb(e),
        }
    }
}
