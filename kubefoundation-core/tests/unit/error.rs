use kubefoundation_core::Error;
use tonic::Code;

fn msg(e: &Error) -> String {
    e.to_status().message().to_string()
}

#[test]
fn test_error_message() {
    assert_eq!(
        msg(&Error::Compacted),
        "etcdserver: mvcc: required revision has been compacted"
    );
    assert_eq!(
        msg(&Error::FutureRevision),
        "etcdserver: required revision is a future revision"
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
    assert_eq!(Error::Compacted.to_status().code(), Code::OutOfRange);
    assert_eq!(Error::FutureRevision.to_status().code(), Code::OutOfRange);
    assert_eq!(
        Error::RequestTooLarge.to_status().code(),
        Code::InvalidArgument
    );
    assert_eq!(Error::Timeout.to_status().code(), Code::Unavailable);
    assert_eq!(Error::LeadershipLost.to_status().code(), Code::Unavailable);
    assert_eq!(Error::LeaseNotFound.to_status().code(), Code::NotFound);
    assert_eq!(Error::LeaseTtlTooLarge.to_status().code(), Code::OutOfRange);
    let timeout = Error::from(foundationdb::FdbError::from_code(1031));
    assert!(matches!(timeout, Error::Timeout));
    assert_eq!(timeout.to_status().code(), Code::Unavailable);
    assert_eq!(msg(&timeout), "etcdserver: request timed out");
    let conflict = Error::from(foundationdb::FdbError::from_code(1020));
    assert_eq!(conflict.to_status().code(), Code::Aborted);
    assert_eq!(msg(&conflict), "etcdserver: transaction conflicted");
    let old = Error::from(foundationdb::FdbError::from_code(1007));
    assert_eq!(old.to_status().code(), Code::Unavailable);
    assert_eq!(msg(&old), "etcdserver: fdb error 1007");
    assert_eq!(
        Error::Unsupported("x").to_status().code(),
        Code::Unimplemented
    );
    assert_eq!(
        Error::Invalid("x").to_status().code(),
        Code::InvalidArgument
    );
    assert_eq!(
        Error::DataLoss("x".into()).to_status().code(),
        Code::DataLoss
    );
    assert_eq!(
        Error::Internal("x".into()).to_status().code(),
        Code::Internal
    );
}

#[test]
fn test_data_loss_redacts_key() {
    let e = Error::data_loss("bad record", b"/registry/pods/secret-name");
    let status = e.to_status();
    let s = status.message();
    assert!(!s.contains("secret-name"));
}
