use bytes::Bytes;

use super::counter::{CounterTarget, counter_target};
use crate::command::{KeySpan, RangeQuery};

fn query(start: &str, end: Option<&str>) -> RangeQuery {
    let start = Bytes::copy_from_slice(start.as_bytes());
    let span = match end {
        Some(end) => KeySpan::Range {
            start,
            end: Bytes::copy_from_slice(end.as_bytes()),
        },
        None => KeySpan::From(start),
    };
    RangeQuery {
        span,
        revision: 0,
        count_only: true,
        limit: 0,
        keys_only: false,
    }
}

#[test]
fn test_fast_path() {
    let cases = [
        (
            "/registry/pods/",
            Some("/registry/pods0"),
            Some(CounterTarget::Prefix("pods")),
        ),
        (
            "/registry/pods/default/",
            Some("/registry/pods/default0"),
            Some(CounterTarget::Prefix("pods/default")),
        ),
        (
            "/registry/apiextensions.k8s.io/customresourcedefinitions/",
            Some("/registry/apiextensions.k8s.io/customresourcedefinitions0"),
            Some(CounterTarget::Prefix(
                "apiextensions.k8s.io/customresourcedefinitions",
            )),
        ),
        (
            "/registry/apps.example.com/widgets/default/",
            Some("/registry/apps.example.com/widgets/default0"),
            Some(CounterTarget::Prefix("apps.example.com/widgets/default")),
        ),
        (
            "/registry/services/specs/",
            Some("/registry/services/specs0"),
            Some(CounterTarget::Prefix("services/specs")),
        ),
        (
            "/registry/services/specs/default/",
            Some("/registry/services/specs/default0"),
            Some(CounterTarget::Prefix("services/specs/default")),
        ),
        (
            "/registry/services/endpoints/kube-system/",
            Some("/registry/services/endpoints/kube-system0"),
            Some(CounterTarget::Prefix("services/endpoints/kube-system")),
        ),
        (
            "/registry/services/",
            Some("/registry/services0"),
            Some(CounterTarget::Prefix("services")),
        ),
        ("/registry/", Some("/registry0"), Some(CounterTarget::Root)),
        ("/registry/", Some("/registry1"), None),
        (
            "/registry/pods//default/",
            Some("/registry/pods//default0"),
            None,
        ),
        ("/registry/pods/", Some("/registry/podt"), None),
        ("/registry/pods", Some("/registry/podt"), None),
        ("/registry/pods/", None, None),
        ("/registry/pods/a", Some("/registry/pods0"), None),
        (
            "/registry/pods/default",
            Some("/registry/pods/default0"),
            None,
        ),
        ("/other/pods/", Some("/other/pods0"), None),
        (
            "/registry/group.io/\u{00e4}/",
            Some("/registry/group.io/\u{00e4}0"),
            None,
        ),
        (
            "/registry/pods/\u{00e4}/",
            Some("/registry/pods/\u{00e4}0"),
            None,
        ),
    ];
    for (start, end, expected) in cases {
        let q = query(start, end);
        assert_eq!(counter_target(&q), expected);
    }

    let mut base = RangeQuery {
        span: KeySpan::Range {
            start: Bytes::from_static(b"/registry/pods/"),
            end: Bytes::from_static(b"/registry/pods0"),
        },
        revision: 1,
        count_only: true,
        limit: 0,
        keys_only: false,
    };
    assert!(counter_target(&base).is_none());

    base.revision = 0;
    base.count_only = false;
    assert_eq!(counter_target(&base), Some(CounterTarget::Prefix("pods")));

    base.span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/"),
        end: Bytes::from_static(b"/registry0"),
    };
    assert_eq!(counter_target(&base), Some(CounterTarget::Root));

    base.span = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/"),
        end: Bytes::from_static(b"/registry/pods0"),
    };
    base.count_only = true;
    base.limit = 10;
    assert_eq!(counter_target(&base), Some(CounterTarget::Prefix("pods")));
}
