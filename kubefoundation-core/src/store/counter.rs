use crate::command::RangeQuery;
use crate::layout::{REGISTRY_PREFIX, resource_of};

pub fn fast_path_resource(query: &RangeQuery) -> Option<&str> {
    if query.revision != 0 || !query.count_only || query.limit != 0 {
        return None;
    }
    let start = query.start.as_ref();
    let resource = resource_of(start)?;
    if start.len() != REGISTRY_PREFIX.len() + resource.len() + 1 {
        return None;
    }
    let end = query.end.as_deref()?;
    (end.strip_suffix(&[b'/' + 1])? == start.strip_suffix(b"/")?).then_some(resource)
}
