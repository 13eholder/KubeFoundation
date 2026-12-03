use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::{
    Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest,
    range_request,
};

use super::kv::{to_cas, to_query};
use crate::Error;
use crate::command::{Compare, KeySpan, Mutation, RangeQuery};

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

fn get_op_with(key: &[u8], f: impl FnOnce(&mut RangeRequest)) -> RequestOp {
    let mut op = get_op(key);
    if let Some(OpRequest::RequestRange(r)) = &mut op.request {
        f(r);
    }
    op
}

fn cas_request(key: &[u8], rev: i64) -> TxnRequest {
    TxnRequest {
        compare: vec![cmp_mod(key, rev)],
        success: vec![put_op(key, b"v")],
        failure: vec![],
    }
}

#[test]
fn test_range_conversion() {
    let q = to_query(&range(b"\x00", b"\x00")).unwrap();
    assert!(matches!(
        &q,
        RangeQuery::List { span, revision: 0, limit: 0, keys_only: false }
            if span == &KeySpan::From(Bytes::new()) && span.start() == b"" && span.end().is_none()
    ));

    let q = to_query(&range(b"a", b"\x00")).unwrap();
    assert!(matches!(
        &q,
        RangeQuery::List { span, .. }
            if span == &KeySpan::From(Bytes::from_static(b"a")) && span.start() == b"a" && span.end().is_none()
    ));

    let mut point_req = range(b"a", b"");
    point_req.limit = 1;
    point_req.revision = 5;
    let q = to_query(&point_req).unwrap();
    assert!(matches!(
        &q,
        RangeQuery::Point { key, revision: 5 } if key == &Bytes::from_static(b"a")
    ));

    let q = to_query(&range(b"a", b"a")).unwrap();
    assert!(matches!(
        &q,
        RangeQuery::List { span, .. }
            if span == &KeySpan::Range {
                start: Bytes::from_static(b"a"),
                end: Bytes::from_static(b"a"),
            } && span.end() == Some(Bytes::from_static(b"a"))
    ));

    let mut req = range(b"a", b"b");
    req.sort_order = range_request::SortOrder::Ascend as i32;
    req.sort_target = range_request::SortTarget::Key as i32;
    assert!(to_query(&req).is_ok());

    let mut req = range(b"a", b"b");
    req.keys_only = true;
    req.limit = 3;
    req.revision = 7;
    let q = to_query(&req).unwrap();
    assert!(matches!(
        q,
        RangeQuery::List {
            revision: 7,
            limit: 3,
            keys_only: true,
            ..
        }
    ));

    let mut req = range(b"a", b"b");
    req.count_only = true;
    req.revision = 7;
    let q = to_query(&req).unwrap();
    assert!(matches!(q, RangeQuery::Count { revision: 7, .. }));
}

#[test]
fn test_range_invalid() {
    let err = to_query(&range(b"", b"")).unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));

    let mut req = range(b"a", b"b");
    req.serializable = true;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Invalid(_)));

    let mut req = range(b"a", b"b");
    req.limit = -1;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Invalid(_)));

    let mut req = range(b"a", b"b");
    req.revision = -1;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Invalid(_)));
}

#[test]
fn test_range_unsupported() {
    let mut req = range(b"a", b"b");
    req.sort_order = range_request::SortOrder::Descend as i32;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Unsupported(_)));

    let mut req = range(b"a", b"b");
    req.sort_target = range_request::SortTarget::Version as i32;
    assert!(matches!(to_query(&req).unwrap_err(), Error::Unsupported(_)));

    let filters: [fn(&mut RangeRequest); 4] = [
        |r| r.min_mod_revision = 1,
        |r| r.max_mod_revision = 5,
        |r| r.min_create_revision = 1,
        |r| r.max_create_revision = 5,
    ];
    for filter in filters {
        let mut req = range(b"a", b"b");
        filter(&mut req);
        assert!(matches!(to_query(&req).unwrap_err(), Error::Unsupported(_)));
    }

    let invalid_combos: [fn(&mut RangeRequest); 5] = [
        |r| {
            r.range_end.clear();
            r.count_only = true;
        },
        |r| {
            r.range_end.clear();
            r.keys_only = true;
        },
        |r| {
            r.range_end.clear();
            r.limit = 2;
        },
        |r| {
            r.count_only = true;
            r.keys_only = true;
        },
        |r| {
            r.count_only = true;
            r.limit = 1;
        },
    ];
    for combo in invalid_combos {
        let mut req = range(b"a", b"b");
        combo(&mut req);
        assert!(matches!(to_query(&req).unwrap_err(), Error::Unsupported(_)));
    }
}

#[test]
fn test_cas_supported() {
    let cas = to_cas(&cas_request(b"k", 3)).unwrap();
    assert_eq!(cas.key, Bytes::from_static(b"k"));
    assert!(matches!(cas.compare, Compare::Mod(3)));
    assert!(
        matches!(&cas.then, Mutation::Put { value, lease: 0 } if value == &Bytes::from_static(b"v"))
    );
    assert!(!cas.get_on_failure);

    let mut req = cas_request(b"k", 0);
    req.success[0].request = Some(OpRequest::RequestPut(PutRequest {
        lease: 5,
        key: Bytes::from_static(b"k"),
        value: Bytes::from_static(b"v"),
        ..PutRequest::default()
    }));
    assert!(matches!(
        to_cas(&req).unwrap().then,
        Mutation::Put { lease: 5, .. }
    ));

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
        failure: vec![RequestOp {
            request: Some(OpRequest::RequestRange(RangeRequest {
                key: Bytes::from_static(b"k"),
                limit: 1,
                ..RangeRequest::default()
            })),
        }],
    };
    let cas = to_cas(&req).unwrap();
    assert!(matches!(cas.compare, Compare::Version(0)));
    assert!(matches!(cas.then, Mutation::Delete));
    assert!(cas.get_on_failure);
}

#[test]
fn test_cas_unsupported() {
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
    req.compare[0].target = CompareTarget::Value as i32;
    req.compare[0].target_union = Some(TargetUnion::Value(Bytes::from_static(b"v")));
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.compare[0].target = CompareTarget::Lease as i32;
    req.compare[0].target_union = Some(TargetUnion::Lease(1));
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.compare[0].target_union = Some(TargetUnion::Version(1));
    assert!(to_cas(&req).is_err());

    let req = cas_request(b"", 0);
    assert!(matches!(to_cas(&req).unwrap_err(), Error::Invalid(_)));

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
    req.success[0] = put_op(b"", b"v");
    assert!(matches!(to_cas(&req).unwrap_err(), Error::Invalid(_)));

    let mut req = cas_request(b"k", 0);
    req.success[0].request = Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
        key: Bytes::from_static(b"k"),
        range_end: Bytes::from_static(b"z"),
        ..DeleteRangeRequest::default()
    }));
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success[0] = RequestOp {
        request: Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
            key: Bytes::from_static(b"k"),
            prev_kv: true,
            ..DeleteRangeRequest::default()
        })),
    };
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.success[0].request = Some(OpRequest::RequestDeleteRange(DeleteRangeRequest::default()));
    assert!(matches!(to_cas(&req).unwrap_err(), Error::Invalid(_)));

    let unsupported_puts: [fn(&mut PutRequest); 3] = [
        |p| p.prev_kv = true,
        |p| p.ignore_value = true,
        |p| p.ignore_lease = true,
    ];
    for unsupported in unsupported_puts {
        let mut req = cas_request(b"k", 0);
        if let Some(OpRequest::RequestPut(p)) = &mut req.success[0].request {
            unsupported(p);
        }
        assert!(matches!(to_cas(&req).unwrap_err(), Error::Unsupported(_)));
    }

    let mut req = cas_request(b"k", 0);
    req.failure = vec![get_op(b"other")];
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.failure = vec![put_op(b"k", b"v")];
    assert!(to_cas(&req).is_err());

    let mut req = cas_request(b"k", 0);
    req.failure = vec![get_op(b"k"), get_op(b"k")];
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

    for failure in [
        get_op_with(b"k", |r| r.revision = 1),
        get_op_with(b"k", |r| r.serializable = true),
        get_op_with(b"k", |r| {
            r.sort_order = range_request::SortOrder::Ascend as i32
        }),
        get_op_with(b"k", |r| r.count_only = true),
        get_op_with(b"k", |r| r.min_mod_revision = 1),
        get_op_with(b"k", |r| r.min_create_revision = 1),
        get_op_with(b"k", |r| r.max_create_revision = 1),
        get_op_with(b"k", |r| r.range_end = Bytes::from_static(b"z")),
    ] {
        let mut req = cas_request(b"k", 0);
        req.failure = vec![failure];
        assert!(to_cas(&req).is_err());
    }
}
