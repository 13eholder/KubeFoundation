use tonic::Status;

use crate::Error;
use crate::error::NOT_COMMITTED;

pub(super) fn to_status(error: &Error) -> Status {
    match error {
        Error::Compacted | Error::FutureRevision | Error::LeaseTtlTooLarge => {
            Status::out_of_range(error.to_string())
        }
        Error::LeaseNotFound => Status::not_found(error.to_string()),
        Error::RequestTooLarge | Error::Invalid(_) => Status::invalid_argument(error.to_string()),
        Error::Timeout | Error::LeadershipLost => Status::unavailable(error.to_string()),
        Error::Unsupported(_) => Status::unimplemented(error.to_string()),
        Error::DataLoss(_) => Status::new(tonic::Code::DataLoss, error.to_string()),
        Error::Internal(_) => Status::internal(error.to_string()),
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

pub(super) fn into_status(error: Error) -> Status {
    to_status(&error)
}
