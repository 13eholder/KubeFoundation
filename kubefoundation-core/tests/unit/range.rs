use bytes::Bytes;

use super::counter::counter_target;
use super::range::build_subranges;
use crate::command::KeySpan;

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
            b"/registry/1/2/3/4/",
            Some(b"/registry/1/2/3/40"),
            Some(b"/1/2/3/4/"),
        ),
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
