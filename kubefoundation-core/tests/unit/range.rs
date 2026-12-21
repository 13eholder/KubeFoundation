// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;

use super::MAX_KEY_BYTES;
use super::counter::counter_target;
use super::range::{build_subranges, validate_range};
use super::write::validate_cas;
use crate::Error;
use crate::command::{CasTxn, Compare, KeySpan, Mutation, RangeQuery};
use crate::config::MAX_MAX_REQUEST_BYTES;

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
fn test_prefix_counter_eligibility() {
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
        let actual = counter_target(&s, 0);

        assert_eq!(actual, expected, "{s:?}");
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

fn cas_put(key: Bytes, value_len: usize) -> CasTxn {
    CasTxn {
        key,
        compare: Compare::Mod(0),
        then: Mutation::Put {
            value: Bytes::from(vec![b'v'; value_len]),
            lease: 0,
        },
        get_on_failure: false,
    }
}

#[test]
fn test_cas_key_limits() {
    let cases = [
        (Bytes::new(), "key is not provided"),
        (
            Bytes::from(vec![b'k'; MAX_KEY_BYTES + 1]),
            "key is too large",
        ),
        (
            Bytes::from(vec![0; MAX_KEY_BYTES / 2 + 1]),
            "key is too large",
        ),
    ];
    for (key, expected) in cases {
        let request = cas_put(key, 1);

        let result = validate_cas(&request);

        assert!(
            matches!(result, Err(Error::Invalid(reason)) if reason == expected),
            "length {}",
            request.key.len()
        );
    }
}

#[test]
fn test_cas_value_limits() {
    let key = Bytes::from(vec![b'k'; MAX_KEY_BYTES]);
    let max = cas_put(key.clone(), MAX_MAX_REQUEST_BYTES);
    let oversized = cas_put(key, MAX_MAX_REQUEST_BYTES + 1);

    let accepted = validate_cas(&max);
    let rejected = validate_cas(&oversized);

    accepted.unwrap();
    assert!(matches!(rejected, Err(Error::RequestTooLarge)));
}

#[test]
fn test_delete_max_key() {
    let request = CasTxn {
        key: Bytes::from(vec![b'k'; MAX_KEY_BYTES]),
        compare: Compare::Mod(1),
        then: Mutation::Delete,
        get_on_failure: false,
    };

    validate_cas(&request).unwrap();
}

#[test]
fn test_range_empty_point() {
    let point = RangeQuery::Point {
        key: Bytes::new(),
        revision: 0,
    };

    let result = validate_range(&point);

    assert!(matches!(result, Err(Error::Invalid("key is not provided"))));
}

#[test]
fn test_range_cursor_limits() {
    for extra in [false, true] {
        let mut key = vec![b'k'; MAX_KEY_BYTES];
        key.push(0);
        if extra {
            key.push(b'x');
        }
        let key = Bytes::from(key);
        let queries = [
            (
                "point",
                RangeQuery::Point {
                    key: key.clone(),
                    revision: 0,
                },
            ),
            (
                "list start",
                RangeQuery::List {
                    span: KeySpan::Range {
                        start: key.clone(),
                        end: Bytes::from_static(b"z"),
                    },
                    revision: 0,
                    keys_only: false,
                },
            ),
            (
                "count",
                RangeQuery::Count {
                    span: KeySpan::From(key.clone()),
                    revision: 0,
                },
            ),
            (
                "page end",
                RangeQuery::Page {
                    span: KeySpan::Range {
                        start: Bytes::from_static(b"a"),
                        end: key,
                    },
                    revision: 0,
                    limit: 10,
                    keys_only: false,
                },
            ),
        ];
        for (shape, query) in queries {
            let result = validate_range(&query);

            if extra {
                assert!(
                    matches!(result, Err(Error::Invalid("key is too large"))),
                    "{shape}"
                );
            } else {
                result.unwrap_or_else(|err| panic!("{shape}: {err}"));
            }
        }
    }
}
