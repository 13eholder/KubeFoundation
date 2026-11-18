use tonic::Status;

use crate::util::fnv1a32;

pub(crate) const NOT_COMMITTED: i32 = 1020;
pub(crate) const TRANSACTION_TIMED_OUT: i32 = 1031;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("etcdserver: mvcc: required revision has been compacted")]
    Compacted,
    #[error("etcdserver: required revision is a future revision")]
    FutureRevision,
    #[error("etcdserver: request is too large")]
    RequestTooLarge,
    #[error("etcdserver: request timed out")]
    Timeout,
    #[error("etcdserver: leader changed")]
    LeadershipLost,
    #[error("etcdserver: requested lease not found")]
    LeaseNotFound,
    #[error("etcdserver: too large lease TTL")]
    LeaseTtlTooLarge,
    #[error("etcdserver: unsupported request: {0}")]
    Unsupported(&'static str),
    #[error("etcdserver: invalid request: {0}")]
    Invalid(&'static str),
    #[error("etcdserver: data loss or corruption detected: {0}")]
    DataLoss(String),
    #[error("etcdserver: internal error: {0}")]
    Internal(String),
    #[error(transparent)]
    Fdb(foundationdb::FdbError),
}

impl Error {
    pub fn data_loss(context: &str, key: &[u8]) -> Self {
        Error::DataLoss(format!("{context}: key digest {:08x}", fnv1a32(key)))
    }

    pub fn to_status(&self) -> Status {
        match self {
            Error::Compacted | Error::FutureRevision | Error::LeaseTtlTooLarge => {
                Status::out_of_range(self.to_string())
            }
            Error::LeaseNotFound => Status::not_found(self.to_string()),
            Error::RequestTooLarge | Error::Invalid(_) => {
                Status::invalid_argument(self.to_string())
            }
            Error::Timeout | Error::LeadershipLost => Status::unavailable(self.to_string()),
            Error::Unsupported(_) => Status::unimplemented(self.to_string()),
            Error::DataLoss(_) => Status::new(tonic::Code::DataLoss, self.to_string()),
            Error::Internal(_) => Status::internal(self.to_string()),
            Error::Fdb(e) => {
                if e.code() == NOT_COMMITTED {
                    Status::aborted("etcdserver: transaction conflicted")
                } else if e.is_retryable() {
                    Status::unavailable(format!("etcdserver: fdb error {}", e.code()))
                } else {
                    Status::internal(format!("etcdserver: internal error: fdb {}", e.code()))
                }
            }
        }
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

impl From<Error> for Status {
    fn from(e: Error) -> Status {
        e.to_status()
    }
}
