use tonic::Code;

use super::to_status;
use crate::Error;

fn msg(e: &Error) -> String {
    to_status(e).message().to_string()
}

#[test]
fn test_error_message() {
    assert_eq!(
        msg(&Error::Compacted),
        "etcdserver: mvcc: required revision has been compacted"
    );
    assert_eq!(
        msg(&Error::FutureRevision),
        "etcdserver: mvcc: required revision is a future revision"
    );
    assert_eq!(
        msg(&Error::RequestTooLarge),
        "etcdserver: request is too large"
    );
    assert_eq!(msg(&Error::Timeout), "etcdserver: request timed out");
    assert_eq!(msg(&Error::LeadershipLost), "etcdserver: leader changed");
    assert_eq!(
        msg(&Error::LeaseNotFound),
        "etcdserver: requested lease not found"
    );
    assert_eq!(
        msg(&Error::LeaseTtlTooLarge),
        "etcdserver: too large lease TTL"
    );
}

#[test]
fn test_error_code() {
    assert_eq!(to_status(&Error::Compacted).code(), Code::OutOfRange);
    assert_eq!(to_status(&Error::FutureRevision).code(), Code::OutOfRange);
    assert_eq!(
        to_status(&Error::RequestTooLarge).code(),
        Code::InvalidArgument
    );
    assert_eq!(to_status(&Error::Timeout).code(), Code::Unavailable);
    assert_eq!(to_status(&Error::LeadershipLost).code(), Code::Unavailable);
    assert_eq!(to_status(&Error::LeaseNotFound).code(), Code::NotFound);
    assert_eq!(to_status(&Error::LeaseTtlTooLarge).code(), Code::OutOfRange);
    let timeout = Error::from(foundationdb::FdbError::from_code(1031));
    assert!(matches!(timeout, Error::Timeout));
    assert_eq!(to_status(&timeout).code(), Code::Unavailable);
    assert_eq!(msg(&timeout), "etcdserver: request timed out");
    let conflict = Error::from(foundationdb::FdbError::from_code(1020));
    assert_eq!(to_status(&conflict).code(), Code::Aborted);
    assert_eq!(msg(&conflict), "etcdserver: transaction conflicted");
    let old = Error::from(foundationdb::FdbError::from_code(1007));
    assert_eq!(to_status(&old).code(), Code::Unavailable);
    assert_eq!(msg(&old), "etcdserver: fdb error 1007");
    assert_eq!(
        to_status(&Error::Unsupported("x")).code(),
        Code::Unimplemented
    );
    assert_eq!(
        to_status(&Error::Invalid("x")).code(),
        Code::InvalidArgument
    );
    assert_eq!(
        to_status(&Error::DataLoss("x".into())).code(),
        Code::DataLoss
    );
    assert_eq!(
        to_status(&Error::Internal("x".into())).code(),
        Code::Internal
    );
}

#[test]
fn test_data_loss_redacts_key() {
    let e = Error::data_loss("bad record", b"/registry/pods/secret-name");
    let status = to_status(&e);
    let s = status.message();
    assert!(!s.contains("secret-name"));
}
