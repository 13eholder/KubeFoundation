use kubefoundation_core::store::{FastPathRange, fast_path_resource, resource_of};

fn fp(start: &str, end: Option<&str>) -> Option<String> {
    fast_path_resource(
        &FastPathRange {
            start: start.as_bytes().to_vec(),
            end: end.map(|e| e.as_bytes().to_vec()),
        },
        0,
        true,
        0,
    )
}

#[test]
fn resource_of_registry_rules() {
    assert_eq!(resource_of(b"/registry/pods/pod-1"), Some("pods".into()));
    assert_eq!(resource_of(b"/registry/pods/"), Some("pods".into()));
    assert_eq!(resource_of(b"/registry/pods"), None);
    assert_eq!(resource_of(b"/registry/"), None);
    assert_eq!(resource_of(b"/other/x/y"), None);
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions/crd-1"),
        Some("apiextensions.k8s.io/customresourcedefinitions".into())
    );
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions"),
        None
    );
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions/"),
        Some("apiextensions.k8s.io/customresourcedefinitions".into())
    );
    assert_eq!(
        resource_of(b"/registry/events.k8s.io/events/evt"),
        Some("events.k8s.io/events".into())
    );
}

#[test]
fn fast_path_admission() {
    assert_eq!(
        fp("/registry/pods/", Some("/registry/pods0")),
        Some("pods".into())
    );
    assert_eq!(fp("/registry/pods/", Some("/registry/podt")), None);
    assert_eq!(fp("/registry/pods", Some("/registry/podt")), None);
    assert_eq!(fp("/registry/pods/", None), None);
    assert_eq!(fp("/registry/pods/a", Some("/registry/pods0")), None);
    let base = FastPathRange {
        start: b"/registry/pods/".to_vec(),
        end: Some(b"/registry/pods0".to_vec()),
    };
    assert!(fast_path_resource(&base, 1, true, 0).is_none());
    assert!(fast_path_resource(&base, 0, false, 0).is_none());
    assert!(fast_path_resource(&base, 0, true, 10).is_none());
}
