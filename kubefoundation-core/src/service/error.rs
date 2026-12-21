// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use tonic::{Code, Status};

use crate::Error;
use crate::error::NOT_COMMITTED;

pub(super) fn status_code_label(code: Code) -> &'static str {
    match code {
        Code::Ok => "ok",
        Code::Cancelled => "cancelled",
        Code::Unknown => "unknown",
        Code::InvalidArgument => "invalid_argument",
        Code::DeadlineExceeded => "deadline_exceeded",
        Code::NotFound => "not_found",
        Code::AlreadyExists => "already_exists",
        Code::PermissionDenied => "permission_denied",
        Code::ResourceExhausted => "resource_exhausted",
        Code::FailedPrecondition => "failed_precondition",
        Code::Aborted => "aborted",
        Code::OutOfRange => "out_of_range",
        Code::Unimplemented => "unimplemented",
        Code::Internal => "internal",
        Code::Unavailable => "unavailable",
        Code::DataLoss => "data_loss",
        Code::Unauthenticated => "unauthenticated",
    }
}

/// Maps domain [`Error`] values to etcd v3.6.5-compatible `tonic::Status` codes and messages.
pub(super) fn into_status(error: Error) -> Status {
    match &error {
        Error::Compacted | Error::FutureRevision | Error::LeaseTtlTooLarge => {
            Status::out_of_range(error.to_string())
        }
        Error::LeaseNotFound => Status::not_found(error.to_string()),
        Error::RequestTooLarge | Error::Invalid(_) | Error::Config(_) => {
            Status::invalid_argument(error.to_string())
        }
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
