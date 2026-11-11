use crate::command::RangeQuery;

pub const REGISTRY_PREFIX: &[u8] = b"/registry/";

pub fn resource_of(key: &[u8]) -> Option<&str> {
    let rest = key.strip_prefix(REGISTRY_PREFIX)?;
    let idx = rest.iter().position(|&b| b == b'/')?;
    let (first, tail) = rest.split_at(idx);
    let tail = &tail[1..];
    if !first.is_ascii() || first.is_empty() {
        return None;
    }
    let resource = if first.contains(&b'.') {
        let idx2 = tail.iter().position(|&b| b == b'/')?;
        let (second, _) = tail.split_at(idx2);
        if second.is_empty() || !second.is_ascii() {
            return None;
        }
        &rest[..idx + 1 + idx2]
    } else {
        first
    };
    std::str::from_utf8(resource).ok()
}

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
