use bytes::Bytes;
use kubefoundation_core::{RangeQuery, fast_path_resource};

fn fp(start: &str, end: Option<&str>) -> Option<String> {
    let query = RangeQuery {
        start: Bytes::copy_from_slice(start.as_bytes()),
        end: end.map(|e| Bytes::copy_from_slice(e.as_bytes())),
        revision: 0,
        count_only: true,
        limit: 0,
        keys_only: false,
    };
    fast_path_resource(&query).map(str::to_owned)
}

#[test]
fn test_fast_path() {
    assert_eq!(
        fp("/registry/pods/", Some("/registry/pods0")),
        Some("pods".into())
    );
    assert_eq!(
        fp(
            "/registry/apiextensions.k8s.io/customresourcedefinitions/",
            Some("/registry/apiextensions.k8s.io/customresourcedefinitions0")
        ),
        Some("apiextensions.k8s.io/customresourcedefinitions".into())
    );
    assert_eq!(fp("/registry/pods/", Some("/registry/podt")), None);
    assert_eq!(fp("/registry/pods", Some("/registry/podt")), None);
    assert_eq!(fp("/registry/pods/", None), None);
    assert_eq!(fp("/registry/pods/a", Some("/registry/pods0")), None);
    assert_eq!(fp("/other/pods/", Some("/other/pods0")), None);
    assert_eq!(
        fp(
            "/registry/group.io/\u{00e4}/",
            Some("/registry/group.io/\u{00e4}0")
        ),
        None
    );
    let mut base = RangeQuery {
        start: Bytes::from_static(b"/registry/pods/"),
        end: Some(Bytes::from_static(b"/registry/pods0")),
        revision: 1,
        count_only: true,
        limit: 0,
        keys_only: false,
    };
    assert!(fast_path_resource(&base).is_none());
    base.revision = 0;
    base.count_only = false;
    assert!(fast_path_resource(&base).is_none());
    base.count_only = true;
    base.limit = 10;
    assert_eq!(fast_path_resource(&base), Some("pods"));
}
