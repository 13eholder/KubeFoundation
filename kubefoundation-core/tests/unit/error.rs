use kubefoundation_core::error::Error;
use tonic::Code;

fn msg(e: &Error) -> String {
    e.to_status().message().to_string()
}

#[test]
fn error_messages_are_byte_exact() {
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
    assert_eq!(
        msg(&Error::CommitUnknown),
        "etcdserver: request timed out, possibly due to connection lost"
    );
    assert_eq!(msg(&Error::Timeout), "etcdserver: request timed out");
}

#[test]
fn error_codes_match_table() {
    assert_eq!(Error::Compacted.to_status().code(), Code::OutOfRange);
    assert_eq!(Error::FutureRevision.to_status().code(), Code::OutOfRange);
    assert_eq!(
        Error::RequestTooLarge.to_status().code(),
        Code::InvalidArgument
    );
    assert_eq!(Error::CommitUnknown.to_status().code(), Code::Unavailable);
    assert_eq!(Error::Timeout.to_status().code(), Code::Unavailable);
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
fn data_loss_hides_key_bytes() {
    let e = Error::data_loss("bad record", b"/registry/pods/secret-name");
    let status = e.to_status();
    let s = status.message();
    assert!(!s.contains("secret-name"));
}
