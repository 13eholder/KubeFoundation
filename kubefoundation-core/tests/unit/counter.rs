use bytes::Bytes;
use kubefoundation_core::command::RangeQuery;
use kubefoundation_core::layout::resource_of;
use kubefoundation_core::store::fast_path_resource;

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
fn test_resource_of() {
    assert_eq!(resource_of(b"/registry/pods/pod-1"), Some("pods"));
    assert_eq!(resource_of(b"/registry/pods/"), Some("pods"));
    assert_eq!(resource_of(b"/registry/pods"), None);
    assert_eq!(resource_of(b"/registry/"), None);
    assert_eq!(resource_of(b"/other/x/y"), None);
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions/crd-1"),
        Some("apiextensions.k8s.io/customresourcedefinitions")
    );
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions"),
        None
    );
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions/"),
        Some("apiextensions.k8s.io/customresourcedefinitions")
    );
    assert_eq!(
        resource_of(b"/registry/events.k8s.io/events/evt"),
        Some("events.k8s.io/events")
    );
    assert_eq!(resource_of(b"/registry/\xFF/name"), None);
    assert_eq!(resource_of(b"/registry/group.io/\xFF/name"), None);
    assert_eq!(resource_of(b"/registry/pods/\xFF"), Some("pods"));
}

#[test]
fn test_fast_path() {
    assert_eq!(
        fp("/registry/pods/", Some("/registry/pods0")),
        Some("pods".into())
    );
    assert_eq!(fp("/registry/pods/", Some("/registry/podt")), None);
    assert_eq!(fp("/registry/pods", Some("/registry/podt")), None);
    assert_eq!(fp("/registry/pods/", None), None);
    assert_eq!(fp("/registry/pods/a", Some("/registry/pods0")), None);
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
    assert!(fast_path_resource(&base).is_none());
}
