// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;

use super::MAX_KEY_BYTES;
use super::counter::counter_target;
use super::range::{build_subranges, validate_range};
use super::write::{estimate_record_tx_bytes, validate_cas};
use crate::Error;
use crate::command::{CasTxn, Compare, KeySpan, Mutation, RangeQuery};
use crate::config::MAX_MAX_REQUEST_BYTES;
use crate::fdb::{FDB_MAX_TX_BYTES, Tx};
use crate::layout::{CHUNK_SIZE, VALUE_HEADER_LEN, storage_key_len_upper_bound};

fn span(start: &[u8], end: Option<&[u8]>) -> KeySpan {
    let start = Bytes::copy_from_slice(start);
    match end {
        Some(end) => KeySpan::Range {
            start,
            end: Bytes::copy_from_slice(end),
        },
        None => KeySpan::From(start),
    }
}

type FastPathCase<'a> = (&'a [u8], Option<&'a [u8]>, Option<&'a [u8]>);

#[test]
fn test_fast_path() {
    let cases: &[FastPathCase<'_>] = &[
        (b"/registry/", Some(b"/registry0"), Some(b"/")),
        (
            b"/registry/pods/default/",
            Some(b"/registry/pods/default0"),
            Some(b"/pods/default/"),
        ),
        (b"/registry//", Some(b"/registry/0"), Some(b"//")),
        (
            b"/registry/bin/\x00\xff/",
            Some(b"/registry/bin/\x00\xff0"),
            Some(b"/bin/\x00\xff/"),
        ),
        (
            b"/registry/1/2/3/",
            Some(b"/registry/1/2/30"),
            Some(b"/1/2/3/"),
        ),
        (b"/registry/1/2/3/4/", Some(b"/registry/1/2/3/40"), None),
        (b"/registry/1/2/3/4/5/", Some(b"/registry/1/2/3/4/50"), None),
        (b"/registry/", Some(b"/registry1"), None),
        (b"/registry/pods/", Some(b"/registry/podt"), None),
        (b"/registry/pods", Some(b"/registry/podt"), None),
        (b"/registry/pods/", None, None),
        (b"/registry/pods/a", Some(b"/registry/pods0"), None),
        (
            b"/registry/pods/default",
            Some(b"/registry/pods/default0"),
            None,
        ),
        (b"/other/pods/", Some(b"/other/pods0"), None),
    ];
    for &(start, end, expected) in cases {
        let s = span(start, end);
        assert_eq!(counter_target(&s, 0), expected);
    }

    let pods = span(b"/registry/pods/", Some(b"/registry/pods0"));
    assert!(counter_target(&pods, 1).is_none());
    assert!(counter_target(&KeySpan::Point(Bytes::from_static(b"/registry/pods/a")), 0).is_none());
}

#[test]
fn test_subrange_partition() {
    assert!(build_subranges(b"m", b"m", &[b"m"]).is_empty());
    assert!(build_subranges(b"z", b"a", &[b"m"]).is_empty());

    assert_eq!(
        build_subranges(b"b", b"y", &[]),
        vec![(b"b".to_vec(), b"y".to_vec())],
    );
    assert_eq!(
        build_subranges(b"b", b"y", &[b"b", b"y"]),
        vec![(b"b".to_vec(), b"y".to_vec())],
    );

    assert_eq!(
        build_subranges(b"b", b"y", &[b"b", b"f", b"m", b"t", b"y"]),
        vec![
            (b"b".to_vec(), b"f".to_vec()),
            (b"f".to_vec(), b"m".to_vec()),
            (b"m".to_vec(), b"t".to_vec()),
            (b"t".to_vec(), b"y".to_vec()),
        ],
    );

    let messy: &[&[u8]] = &[b"a", b"b", b"f", b"f", b"d", b"m", b"y", b"z"];
    assert_eq!(
        build_subranges(b"b", b"y", messy),
        vec![
            (b"b".to_vec(), b"f".to_vec()),
            (b"f".to_vec(), b"m".to_vec()),
            (b"m".to_vec(), b"y".to_vec()),
        ],
    );
}

#[test]
fn test_max_put_budget() {
    let mut key = b"/registry/services/specs/default/".to_vec();
    key.resize(MAX_KEY_BYTES, b'k');
    let bound = storage_key_len_upper_bound(MAX_KEY_BYTES);
    let value_ops = MAX_MAX_REQUEST_BYTES.div_ceil(CHUNK_SIZE) * Tx::cost_atomic_op(bound, 0)
        + MAX_MAX_REQUEST_BYTES
        + VALUE_HEADER_LEN;
    let worst_case = value_ops
        + estimate_record_tx_bytes(&key, bound)
        + Tx::cost_read_conflict(bound)
        + Tx::cost_set(bound, 0)
        + Tx::cost_clear(bound)
        + 4096;
    assert!(worst_case <= FDB_MAX_TX_BYTES as usize);
}

#[test]
fn test_mvcc_request_guardrails() {
    let max_key = Bytes::from(vec![b'k'; MAX_KEY_BYTES]);
    let over_key = Bytes::from(vec![b'k'; MAX_KEY_BYTES + 1]);
    let nul_heavy = Bytes::from(vec![0u8; MAX_KEY_BYTES / 2 + 1]);
    let cas_put = |key: Bytes, value_len: usize| CasTxn {
        key,
        compare: Compare::Mod(0),
        then: Mutation::Put {
            value: Bytes::from(vec![b'v'; value_len]),
            lease: 0,
        },
        get_on_failure: false,
    };

    assert!(matches!(
        validate_cas(&cas_put(Bytes::new(), 1)),
        Err(Error::Invalid("key is not provided"))
    ));
    assert!(validate_cas(&cas_put(max_key.clone(), MAX_MAX_REQUEST_BYTES)).is_ok());
    assert!(matches!(
        validate_cas(&cas_put(over_key, 1)),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(matches!(
        validate_cas(&cas_put(nul_heavy, 1)),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(matches!(
        validate_cas(&cas_put(max_key.clone(), MAX_MAX_REQUEST_BYTES + 1)),
        Err(Error::RequestTooLarge)
    ));
    assert!(
        validate_cas(&CasTxn {
            key: max_key.clone(),
            compare: Compare::Mod(1),
            then: Mutation::Delete,
            get_on_failure: false,
        })
        .is_ok()
    );

    let mut continue_max = max_key.to_vec();
    continue_max.push(0);
    let continue_max = Bytes::from(continue_max);
    let mut over_bound = continue_max.to_vec();
    over_bound.push(b'x');
    let over_bound = Bytes::from(over_bound);

    assert!(matches!(
        validate_range(&RangeQuery::Point {
            key: Bytes::new(),
            revision: 0,
        }),
        Err(Error::Invalid("key is not provided"))
    ));
    assert!(
        validate_range(&RangeQuery::Point {
            key: continue_max.clone(),
            revision: 0,
        })
        .is_ok()
    );
    assert!(matches!(
        validate_range(&RangeQuery::Point {
            key: over_bound.clone(),
            revision: 0,
        }),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(
        validate_range(&RangeQuery::List {
            span: KeySpan::Range {
                start: continue_max.clone(),
                end: continue_max.clone(),
            },
            revision: 0,
            keys_only: false,
        })
        .is_ok()
    );
    assert!(matches!(
        validate_range(&RangeQuery::List {
            span: KeySpan::Range {
                start: over_bound.clone(),
                end: continue_max.clone(),
            },
            revision: 0,
            keys_only: false,
        }),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(matches!(
        validate_range(&RangeQuery::Count {
            span: KeySpan::From(over_bound.clone()),
            revision: 0,
        }),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(matches!(
        validate_range(&RangeQuery::Page {
            span: KeySpan::Range {
                start: continue_max,
                end: over_bound,
            },
            revision: 0,
            limit: 10,
            keys_only: false,
        }),
        Err(Error::Invalid("key is too large"))
    ));
}
