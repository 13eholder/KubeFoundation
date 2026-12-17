// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use tonic::Code;

use super::{into_status, status_code_label};
use crate::Error;

#[test]
fn test_etcd_error_status() {
    let cases = [
        (
            Error::Compacted,
            Code::OutOfRange,
            "etcdserver: mvcc: required revision has been compacted",
        ),
        (
            Error::FutureRevision,
            Code::OutOfRange,
            "etcdserver: mvcc: required revision is a future revision",
        ),
        (
            Error::Timeout,
            Code::Unavailable,
            "etcdserver: request timed out",
        ),
        (
            Error::LeadershipLost,
            Code::Unavailable,
            "etcdserver: leader changed",
        ),
        (
            Error::LeaseNotFound,
            Code::NotFound,
            "etcdserver: requested lease not found",
        ),
        (
            Error::LeaseTtlTooLarge,
            Code::OutOfRange,
            "etcdserver: too large lease TTL",
        ),
        (
            Error::RequestTooLarge,
            Code::InvalidArgument,
            "etcdserver: request is too large",
        ),
    ];
    for (err, code, message) in cases {
        let status = into_status(err);
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), message);
    }

    let timeout = Error::from(foundationdb::FdbError::from_code(1031));
    assert!(matches!(timeout, Error::Timeout));
    let timeout_status = into_status(timeout);
    assert_eq!(timeout_status.code(), Code::Unavailable);
    assert_eq!(timeout_status.message(), "etcdserver: request timed out");

    let conflict_status = into_status(Error::from(foundationdb::FdbError::from_code(1020)));
    assert_eq!(conflict_status.code(), Code::Aborted);
    assert_eq!(
        conflict_status.message(),
        "etcdserver: transaction conflicted"
    );

    let retryable_status = into_status(Error::from(foundationdb::FdbError::from_code(1007)));
    assert_eq!(retryable_status.code(), Code::Unavailable);
    assert_eq!(retryable_status.message(), "etcdserver: fdb error 1007");

    let non_retryable = foundationdb::FdbError::from_code(2000);
    assert!(!non_retryable.is_retryable());
    let non_retryable_status = into_status(Error::from(non_retryable));
    assert_eq!(non_retryable_status.code(), Code::Internal);
    assert_eq!(
        non_retryable_status.message(),
        "etcdserver: internal error: fdb 2000"
    );
}

#[test]
fn test_data_loss_redacts_key() {
    let e = Error::data_loss("bad record", b"/registry/pods/secret-name");
    let status = into_status(e);
    assert!(!status.message().contains("secret-name"));
}

#[test]
fn test_status_code_label() {
    assert_eq!(status_code_label(Code::Ok), "ok");
    assert_eq!(status_code_label(Code::InvalidArgument), "invalid_argument");
    assert_eq!(status_code_label(Code::OutOfRange), "out_of_range");
    assert_eq!(status_code_label(Code::NotFound), "not_found");
    assert_eq!(status_code_label(Code::Aborted), "aborted");
    assert_eq!(status_code_label(Code::Unavailable), "unavailable");
    assert_eq!(status_code_label(Code::DataLoss), "data_loss");
    assert_eq!(status_code_label(Code::Unimplemented), "unimplemented");
    assert_eq!(status_code_label(Code::Internal), "internal");
}
