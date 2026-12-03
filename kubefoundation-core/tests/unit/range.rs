use bytes::Bytes;

use super::counter::counter_target;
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
            b"/registry/pods/",
            Some(b"/registry/pods0"),
            Some(b"/pods/"),
        ),
        (
            b"/registry/pods/default/",
            Some(b"/registry/pods/default0"),
            Some(b"/pods/default/"),
        ),
        (
            b"/registry/apiextensions.k8s.io/customresourcedefinitions/",
            Some(b"/registry/apiextensions.k8s.io/customresourcedefinitions0"),
            Some(b"/apiextensions.k8s.io/customresourcedefinitions/"),
        ),
        (
            b"/registry/apps.example.com/widgets/default/",
            Some(b"/registry/apps.example.com/widgets/default0"),
            Some(b"/apps.example.com/widgets/default/"),
        ),
        (
            b"/registry/services/specs/",
            Some(b"/registry/services/specs0"),
            Some(b"/services/specs/"),
        ),
        (
            b"/registry/services/specs/default/",
            Some(b"/registry/services/specs/default0"),
            Some(b"/services/specs/default/"),
        ),
        (
            b"/registry/services/endpoints/kube-system/",
            Some(b"/registry/services/endpoints/kube-system0"),
            Some(b"/services/endpoints/kube-system/"),
        ),
        (
            b"/registry/services/",
            Some(b"/registry/services0"),
            Some(b"/services/"),
        ),
        (b"/registry//", Some(b"/registry/0"), Some(b"//")),
        (
            b"/registry/pods//default/",
            Some(b"/registry/pods//default0"),
            Some(b"/pods//default/"),
        ),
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

    let pods = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/"),
        end: Bytes::from_static(b"/registry/pods0"),
    };
    assert!(counter_target(&pods, 1).is_none());
    assert_eq!(counter_target(&pods, 0), Some(b"/pods/".as_slice()));

    let root = KeySpan::Range {
        start: Bytes::from_static(b"/registry/"),
        end: Bytes::from_static(b"/registry0"),
    };
    assert_eq!(counter_target(&root, 0), Some(b"/".as_slice()));
    assert!(counter_target(&KeySpan::Point(Bytes::from_static(b"/registry/pods/a")), 0).is_none());
}
