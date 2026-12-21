// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use kubefoundation_proto::Message;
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

fn span() -> KeySpan {
    KeySpan::Range {
        start: Bytes::from_static(b"a"),
        end: Bytes::from_static(b"b"),
    }
}

#[test]
fn test_range_point() {
    for limit in [0, 1] {
        let mut req = range(b"a", b"");
        req.limit = limit;
        req.revision = 5;

        let query = to_query(&req).unwrap();

        assert!(
            matches!(query, RangeQuery::Point { key, revision: 5 } if key == b"a".as_slice()),
            "limit {limit}"
        );
    }
}

#[test]
fn test_range_list() {
    let cases = [
        (range(b"\0", b"\0"), KeySpan::From(Bytes::new())),
        (range(b"a", b"\0"), KeySpan::From(Bytes::from_static(b"a"))),
        (
            range(b"a", b"a"),
            KeySpan::Range {
                start: Bytes::from_static(b"a"),
                end: Bytes::from_static(b"a"),
            },
        ),
    ];
    for (req, expected) in cases {
        let query = to_query(&req).unwrap();

        assert!(
            matches!(query, RangeQuery::List { span, revision: 0, keys_only: false } if span == expected),
            "{req:?}"
        );
    }
}

#[test]
fn test_range_ascending_keys() {
    let mut req = range(b"a", b"b");
    req.sort_order = range_request::SortOrder::Ascend as i32;
    req.sort_target = range_request::SortTarget::Key as i32;
    req.keys_only = true;
    req.revision = 5;

    let query = to_query(&req).unwrap();

    assert!(
        matches!(query, RangeQuery::List { span: keys, revision: 5, keys_only: true } if keys == span())
    );
}

#[test]
fn test_range_page() {
    let mut req = range(b"a", b"b");
    req.keys_only = true;
    req.limit = 3;
    req.revision = 7;

    let query = to_query(&req).unwrap();

    assert!(
        matches!(query, RangeQuery::Page { span: keys, revision: 7, limit: 3, keys_only: true } if keys == span())
    );
}

#[test]
fn test_range_count() {
    for rev in [0, 7] {
        let mut req = range(b"a", b"b");
        req.count_only = true;
        req.revision = rev;

        let query = to_query(&req).unwrap();

        assert!(
            matches!(query, RangeQuery::Count { span: keys, revision } if keys == span() && revision == rev)
        );
    }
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

        let result = to_query(&req);

        assert!(
            matches!(result, Err(Error::Invalid(_))),
            "{req:?}: {result:?}"
        );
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

        let result = to_query(&req);

        assert!(
            matches!(result, Err(Error::Unsupported(_))),
            "{req:?}: {result:?}"
        );
    }
}

#[test]
fn test_cas_put() {
    for (revision, lease, get_on_failure) in [(3, 0, false), (0, 5, false), (7, 8, true)] {
        let mut req = cas_request(b"k", revision);
        let Some(OpRequest::RequestPut(put)) = &mut req.success[0].request else {
            unreachable!()
        };
        put.lease = lease;
        if get_on_failure {
            req.failure.push(get_op(b"k"));
        }

        let cas = to_cas(&req, TEST_MAX_REQUEST_BYTES).unwrap();

        assert_eq!(cas.key, b"k".as_slice());
        assert_eq!(cas.compare, Compare::Mod(revision));
        assert!(
            matches!(cas.then, Mutation::Put { value, lease: id } if value == b"v".as_slice() && id == lease)
        );
        assert_eq!(cas.get_on_failure, get_on_failure);
    }
}

#[test]
fn test_cas_delete() {
    for version in [Some(0), Some(5), None] {
        let mut req = cas_request(b"k", 0);
        req.compare = version
            .into_iter()
            .map(|v| ProtoCompare {
                target: CompareTarget::Version as i32,
                target_union: Some(TargetUnion::Version(v)),
                ..cmp_mod(b"k", 0)
            })
            .collect();
        req.success[0].request = Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
            key: Bytes::from_static(b"k"),
            ..Default::default()
        }));
        req.failure = vec![get_op_with(b"k", |r| r.limit = 1)];

        let cas = to_cas(&req, TEST_MAX_REQUEST_BYTES).unwrap();

        assert_eq!(cas.key, b"k".as_slice());
        assert_eq!(
            cas.compare,
            version.map_or(Compare::Always, Compare::Version)
        );
        assert!(matches!(cas.then, Mutation::Delete));
        assert!(cas.get_on_failure);
    }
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

        let result = to_cas(&req, TEST_MAX_REQUEST_BYTES);

        assert!(
            matches!(result, Err(Error::Invalid(_))),
            "{req:?}: {result:?}"
        );
    }
}

#[test]
fn test_cas_unsupported() {
    let unsupported_cases: [fn(&mut TxnRequest); 31] = [
        |req| {
            req.compare.clear();
            req.success.push(put_op(b"other", b"v"));
        },
        |req| {
            req.compare.clear();
            req.failure = vec![get_op(b"other")];
        },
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

        let result = to_cas(&req, TEST_MAX_REQUEST_BYTES);

        assert!(
            matches!(result, Err(Error::Unsupported(_))),
            "{req:?}: {result:?}"
        );
    }
}

#[test]
fn test_txn_encoded_limit() {
    let mut request = cas_request(b"k", 0);
    request.success[0] = put_op(b"k", &vec![b'v'; 65_512]);
    assert_eq!(request.encoded_len(), 65_536);

    let exact = to_cas(&request, 65_536);
    let over = to_cas(&request, 65_535);

    assert!(exact.is_ok());
    assert!(matches!(over, Err(Error::RequestTooLarge)));
}

#[test]
fn test_watch_conversion() {
    let cases = [
        (
            b"a".as_slice(),
            b"".as_slice(),
            KeySpan::Point(Bytes::from_static(b"a")),
            0,
            false,
            false,
        ),
        (b"a", b"b", span(), 43, true, false),
        (b"\0", b"\0", KeySpan::From(Bytes::new()), 7, false, true),
        (
            b"a",
            b"\0",
            KeySpan::From(Bytes::from_static(b"a")),
            18,
            true,
            true,
        ),
    ];
    for (key, end, expected, start_revision, prev_kv, progress_notify) in cases {
        let request = WatchCreateRequest {
            key: Bytes::copy_from_slice(key),
            range_end: Bytes::copy_from_slice(end),
            start_revision,
            prev_kv,
            progress_notify,
            ..Default::default()
        };

        let watch = to_watch(request).unwrap();

        assert_eq!(watch.filter.keys, expected);
        assert_eq!(watch.filter.prev_kv, prev_kv);
        assert_eq!(watch.start_revision, start_revision);
        assert_eq!(watch.progress_notify, progress_notify);
    }
}

#[test]
fn test_watch_invalid() {
    let empty = WatchCreateRequest::default();
    let negative = WatchCreateRequest {
        key: Bytes::from_static(b"a"),
        start_revision: -1,
        ..Default::default()
    };
    for (request, expected) in [
        (empty, "key is not provided"),
        (negative, "start revision must not be negative"),
    ] {
        let result = to_watch(request);

        assert!(
            matches!(result, Err(Error::Invalid(reason)) if reason == expected),
            "{result:?}"
        );
    }
}

#[test]
fn test_watch_unsupported() {
    let base = WatchCreateRequest {
        key: Bytes::from_static(b"a"),
        ..Default::default()
    };
    let cases = [
        WatchCreateRequest {
            watch_id: 42,
            ..base.clone()
        },
        WatchCreateRequest {
            fragment: true,
            ..base.clone()
        },
        WatchCreateRequest {
            filters: vec![1],
            ..base
        },
    ];
    for request in cases {
        let result = to_watch(request.clone());

        assert!(
            matches!(result, Err(Error::Unsupported(_))),
            "{request:?}: {result:?}"
        );
    }
}

#[test]
fn test_watch_cursor_bounds() {
    for bound in ["key", "range_end"] {
        let mut cursor = vec![b'k'; MAX_KEY_BYTES];
        cursor.push(0);
        let request = |cursor: &[u8]| {
            let cursor = Bytes::copy_from_slice(cursor);
            let (key, range_end) = if bound == "key" {
                (cursor, Bytes::from_static(b"\0"))
            } else {
                (Bytes::from_static(b"a"), cursor)
            };
            WatchCreateRequest {
                key,
                range_end,
                ..Default::default()
            }
        };

        let exact = to_watch(request(&cursor));
        cursor.push(b'x');
        let over = to_watch(request(&cursor));

        assert!(exact.is_ok(), "{bound}");
        assert!(
            matches!(over, Err(Error::Invalid("key is too large"))),
            "{bound}"
        );
    }
}
