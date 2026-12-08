use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::{
    Compare as ProtoCompare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest,
    WatchCreateRequest, range_request,
};

use super::kv::{to_cas, to_query};
use super::watch::to_watch;
use crate::Error;
use crate::command::{Compare, KeySpan, Mutation, RangeQuery};
use crate::mvcc::MAX_KEY_BYTES;

const TEST_MAX_REQUEST_BYTES: usize = 1_572_864;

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
        RangeQuery::List { span, revision: 0, keys_only: false }
            if span == &KeySpan::From(Bytes::new())
    ));

    let q = to_query(&range(b"a", b"\x00")).unwrap();
    assert!(matches!(
        &q,
        RangeQuery::List { span, .. } if span == &KeySpan::From(Bytes::from_static(b"a"))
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
            }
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
        RangeQuery::Page {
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
    let cases: [fn(&mut RangeRequest); 4] = [
        |r| {
            r.key.clear();
            r.range_end.clear();
        },
        |r| r.serializable = true,
        |r| r.limit = -1,
        |r| r.revision = -1,
    ];
    for mutate in cases {
        let mut req = range(b"a", b"b");
        mutate(&mut req);
        assert!(matches!(to_query(&req), Err(Error::Invalid(_))));
    }
}

#[test]
fn test_range_unsupported() {
    let cases: [fn(&mut RangeRequest); 11] = [
        |r| r.sort_order = range_request::SortOrder::Descend as i32,
        |r| r.sort_target = range_request::SortTarget::Version as i32,
        |r| r.min_mod_revision = 1,
        |r| r.max_mod_revision = 5,
        |r| r.min_create_revision = 1,
        |r| r.max_create_revision = 5,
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
    for mutate in cases {
        let mut req = range(b"a", b"b");
        mutate(&mut req);
        assert!(matches!(to_query(&req), Err(Error::Unsupported(_))));
    }
}

#[test]
fn test_cas_supported() {
    let cas = to_cas(&cas_request(b"k", 3), TEST_MAX_REQUEST_BYTES).unwrap();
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
        to_cas(&req, TEST_MAX_REQUEST_BYTES).unwrap().then,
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
    let cas = to_cas(&req, TEST_MAX_REQUEST_BYTES).unwrap();
    assert!(matches!(cas.compare, Compare::Version(0)));
    assert!(matches!(cas.then, Mutation::Delete));
    assert!(cas.get_on_failure);
}

#[test]
fn test_cas_invalid() {
    let invalid_cases: [fn(&mut TxnRequest); 4] = [
        |req| req.compare[0].key.clear(),
        |req| req.success[0] = put_op(b"", b"v"),
        |req| {
            req.success[0].request =
                Some(OpRequest::RequestDeleteRange(DeleteRangeRequest::default()));
        },
        |req| req.failure = vec![get_op_with(b"k", |r| r.serializable = true)],
    ];
    for mutate in invalid_cases {
        let mut req = cas_request(b"k", 0);
        mutate(&mut req);
        assert!(matches!(
            to_cas(&req, TEST_MAX_REQUEST_BYTES),
            Err(Error::Invalid(_))
        ));
    }
}

#[test]
fn test_cas_unsupported() {
    let unsupported_cases: [fn(&mut TxnRequest); 29] = [
        |req| req.compare.push(cmp_mod(b"k", 0)),
        |req| req.compare[0].result = CompareResult::Greater as i32,
        |req| req.compare[0].range_end = Bytes::from_static(b"z"),
        |req| {
            req.compare[0].target = CompareTarget::Create as i32;
            req.compare[0].target_union = Some(TargetUnion::CreateRevision(0));
        },
        |req| {
            req.compare[0].target = CompareTarget::Value as i32;
            req.compare[0].target_union = Some(TargetUnion::Value(Bytes::from_static(b"v")));
        },
        |req| {
            req.compare[0].target = CompareTarget::Lease as i32;
            req.compare[0].target_union = Some(TargetUnion::Lease(1));
        },
        |req| req.compare[0].target_union = Some(TargetUnion::Version(1)),
        |req| req.compare[0].key = Bytes::from_static(b"a"),
        |req| req.success.clear(),
        |req| req.success[0] = get_op(b"k"),
        |req| req.success[0] = put_op(b"other", b"v"),
        |req| {
            req.success[0].request = Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
                key: Bytes::from_static(b"k"),
                range_end: Bytes::from_static(b"z"),
                ..DeleteRangeRequest::default()
            }));
        },
        |req| {
            req.success[0].request = Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
                key: Bytes::from_static(b"k"),
                prev_kv: true,
                ..DeleteRangeRequest::default()
            }));
        },
        |req| {
            if let Some(OpRequest::RequestPut(p)) = &mut req.success[0].request {
                p.prev_kv = true;
            }
        },
        |req| {
            if let Some(OpRequest::RequestPut(p)) = &mut req.success[0].request {
                p.ignore_value = true;
            }
        },
        |req| {
            if let Some(OpRequest::RequestPut(p)) = &mut req.success[0].request {
                p.ignore_lease = true;
            }
        },
        |req| req.failure = vec![get_op(b"other")],
        |req| req.failure = vec![put_op(b"k", b"v")],
        |req| req.failure = vec![get_op(b"k"), get_op(b"k")],
        |req| req.failure = vec![get_op_with(b"k", |r| r.keys_only = true)],
        |req| req.failure = vec![get_op_with(b"k", |r| r.limit = 2)],
        |req| req.failure = vec![get_op_with(b"k", |r| r.revision = 1)],
        |req| {
            req.failure = vec![get_op_with(b"k", |r| {
                r.sort_order = range_request::SortOrder::Ascend as i32
            })]
        },
        |req| req.failure = vec![get_op_with(b"k", |r| r.count_only = true)],
        |req| req.failure = vec![get_op_with(b"k", |r| r.min_mod_revision = 1)],
        |req| req.failure = vec![get_op_with(b"k", |r| r.max_mod_revision = 1)],
        |req| req.failure = vec![get_op_with(b"k", |r| r.min_create_revision = 1)],
        |req| req.failure = vec![get_op_with(b"k", |r| r.max_create_revision = 1)],
        |req| {
            req.failure = vec![get_op_with(b"k", |r| {
                r.range_end = Bytes::from_static(b"z")
            })]
        },
    ];
    for mutate in unsupported_cases {
        let mut req = cas_request(b"k", 0);
        mutate(&mut req);
        assert!(matches!(
            to_cas(&req, TEST_MAX_REQUEST_BYTES),
            Err(Error::Unsupported(_))
        ));
    }
}

#[test]
fn test_request_size_guardrails() {
    let max_key = vec![b'k'; MAX_KEY_BYTES];
    let over_key = vec![b'k'; MAX_KEY_BYTES + 1];
    let nul_heavy = vec![0u8; MAX_KEY_BYTES / 2 + 1];

    assert!(to_cas(&cas_request(&max_key, 0), TEST_MAX_REQUEST_BYTES).is_ok());
    assert!(matches!(
        to_cas(&cas_request(&over_key, 0), TEST_MAX_REQUEST_BYTES),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(matches!(
        to_cas(&cas_request(&nul_heavy, 0), TEST_MAX_REQUEST_BYTES),
        Err(Error::Invalid("key is too large"))
    ));

    let mut continue_max = max_key.clone();
    continue_max.push(0);
    assert!(to_query(&range(&continue_max, b"\x00")).is_ok());
    let mut over_bound = continue_max.clone();
    over_bound.push(b'x');
    assert!(matches!(
        to_query(&range(&over_bound, b"\x00")),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(
        to_watch(WatchCreateRequest {
            key: Bytes::from(continue_max),
            range_end: Bytes::from_static(b"\x00"),
            ..Default::default()
        })
        .is_ok()
    );
    assert!(matches!(
        to_watch(WatchCreateRequest {
            key: Bytes::from(over_bound),
            ..Default::default()
        }),
        Err(Error::Invalid("key is too large"))
    ));

    let mut big_put = cas_request(b"k", 0);
    big_put.success[0] = put_op(b"k", &vec![b'v'; 1024]);
    assert!(matches!(to_cas(&big_put, 512), Err(Error::RequestTooLarge)));

    let mut framed_over = cas_request(b"k", 0);
    framed_over.success[0] = put_op(b"k", &vec![b'v'; 65_534]);
    assert!(matches!(
        to_cas(&framed_over, 65_536),
        Err(Error::RequestTooLarge)
    ));

    let mut fdb_budget_over = cas_request(&max_key, 0);
    fdb_budget_over.success[0] = put_op(&max_key, &vec![b'v'; 7 * 1024 * 1024]);
    assert!(matches!(
        to_cas(&fdb_budget_over, 8 * 1024 * 1024),
        Err(Error::RequestTooLarge)
    ));
}
