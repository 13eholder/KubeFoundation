use bytes::Bytes;
use kubefoundation_core::error::Error;
use kubefoundation_core::service::kv::{to_cas, to_query};
use kubefoundation_core::store::{Compare, Mutation};
use kubefoundation_core::value::MAX_VALUE_BYTES;
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::{
    Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest,
    range_request,
};

fn range(key: &[u8], end: &[u8]) -> RangeRequest {
    RangeRequest {
        key: Bytes::copy_from_slice(key),
        range_end: Bytes::copy_from_slice(end),
        ..RangeRequest::default()
    }
}

fn cmp_mod(key: &[u8], rev: i64) -> ProtoCompare {
    ProtoCompare {
        result: CompareResult::Equal as i32,
        target: CompareTarget::Mod as i32,
        key: Bytes::copy_from_slice(key),
        target_union: Some(TargetUnion::ModRevision(rev)),
        range_end: Bytes::new(),
    }
}

fn put_op(key: &[u8], value: &[u8]) -> RequestOp {
    RequestOp {
        request: Some(OpRequest::RequestPut(PutRequest {
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
            ..PutRequest::default()
        })),
    }
}

fn get_op(key: &[u8]) -> RequestOp {
    RequestOp {
        request: Some(OpRequest::RequestRange(RangeRequest {
            key: Bytes::copy_from_slice(key),
            ..RangeRequest::default()
        })),
    }
}

fn cas_request(key: &[u8], rev: i64) -> TxnRequest {
    TxnRequest {
        compare: vec![cmp_mod(key, rev)],
        success: vec![put_op(key, b"v")],
        failure: vec![],
    }
}

#[test]
fn range_semantics_etcd_compatible() {
    let err = to_query(&range(b"", b"")).unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));

    let q = to_query(&range(b"\x00", b"\x00")).unwrap();
    assert_eq!(q.start, Bytes::new());
    assert_eq!(q.end, None);

    let q = to_query(&range(b"a", b"\x00")).unwrap();
    assert_eq!(q.start, Bytes::from_static(b"a"));
    assert_eq!(q.end, None);

    let q = to_query(&range(b"a", b"")).unwrap();
    assert_eq!(q.end, Some(Bytes::from_static(b"a\x00")));

    let q = to_query(&range(b"a", b"a")).unwrap();
    assert_eq!(q.end, Some(Bytes::from_static(b"a")));

    let mut req = range(b"a", b"b");
    req.serializable = true;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Invalid(_)));

    let mut req = range(b"a", b"b");
    req.sort_order = range_request::SortOrder::Descend as i32;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Unsupported(_)));

    let mut req = range(b"a", b"b");
    req.sort_target = range_request::SortTarget::Version as i32;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Unsupported(_)));

    let mut req = range(b"a", b"b");
    req.max_mod_revision = 5;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Unsupported(_)));

    let mut req = range(b"a", b"b");
    req.limit = -1;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Invalid(_)));
}

#[test]
fn cas_accepts_supported_shapes() {
    let (cas, else_get) = to_cas(&cas_request(b"k", 3)).unwrap();
    assert_eq!(cas.key, Bytes::from_static(b"k"));
    assert!(matches!(cas.compare, Compare::Mod(3)));
    assert!(matches!(&cas.then, Mutation::Put { value } if value == &Bytes::from_static(b"v")));
    assert!(!else_get);

    let req = TxnRequest {
        compare: vec![ProtoCompare {
            target: CompareTarget::Version as i32,
            target_union: Some(TargetUnion::Version(0)),
            ..cmp_mod(b"k", 0)
        }],
        success: vec![RequestOp {
            request: Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
                key: Bytes::from_static(b"k"),
                ..DeleteRangeRequest::default()
            })),
        }],
        failure: vec![get_op(b"k")],
    };
    let (cas, else_get) = to_cas(&req).unwrap();
    assert!(matches!(cas.compare, Compare::Version(0)));
    assert!(matches!(cas.then, Mutation::Delete));
    assert!(cas.get_on_failure);
    assert!(else_get);
}

#[test]
fn cas_rejects_unsupported_shapes() {
    let mut req = cas_request(b"k", 0);
    req.compare.push(cmp_mod(b"k", 0));
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.compare[0].result = CompareResult::Greater as i32;
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.compare[0].range_end = Bytes::from_static(b"z");
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.compare[0].target = CompareTarget::Create as i32;
    req.compare[0].target_union = Some(TargetUnion::CreateRevision(0));
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.compare[0].key = Bytes::from_static(b"a");
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success.clear();
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success[0] = get_op(b"k");
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success[0] = put_op(b"other", b"v");
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success[0].request = Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
        key: Bytes::from_static(b"k"),
        range_end: Bytes::from_static(b"z"),
        ..DeleteRangeRequest::default()
    }));
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success[0].request = Some(OpRequest::RequestPut(PutRequest {
        lease: 5,
        key: Bytes::from_static(b"k"),
        value: Bytes::from_static(b"v"),
        ..PutRequest::default()
    }));
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.failure = vec![get_op(b"other")];
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.failure = vec![put_op(b"k", b"v")];
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.failure = vec![RequestOp {
        request: Some(OpRequest::RequestRange(RangeRequest {
            keys_only: true,
            key: Bytes::from_static(b"k"),
            ..RangeRequest::default()
        })),
    }];
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.failure = vec![RequestOp {
        request: Some(OpRequest::RequestRange(RangeRequest {
            limit: 2,
            key: Bytes::from_static(b"k"),
            ..RangeRequest::default()
        })),
    }];
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success[0].request = Some(OpRequest::RequestPut(PutRequest {
        key: Bytes::from_static(b"k"),
        value: Bytes::from(vec![0u8; MAX_VALUE_BYTES + 1]),
        ..PutRequest::default()
    }));
    assert!(matches!(to_cas(&req).unwrap_err(), Error::RequestTooLarge));
}
