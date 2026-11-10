use crate::layout::{PrefixEnd, prefix_end};

pub const REGISTRY_PREFIX: &[u8] = b"/registry/";

pub fn resource_of(key: &[u8]) -> Option<String> {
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
        format!(
            "{}/{}",
            String::from_utf8_lossy(first),
            String::from_utf8_lossy(second)
        )
    } else {
        String::from_utf8_lossy(first).into_owned()
    };
    Some(resource)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FastPathRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

pub fn fast_path_resource(
    range: &FastPathRange,
    revision: i64,
    count_only: bool,
    limit: i64,
) -> Option<String> {
    if revision != 0 || !count_only || limit != 0 {
        return None;
    }
    let start = range.start.as_slice();
    let end = range.end.as_ref()?;
    let resource = resource_of(start)?;
    let expected_start = format!("/registry/{resource}/").into_bytes();
    if start != expected_start {
        return None;
    }
    match prefix_end(&expected_start) {
        PrefixEnd::At(canonical) if canonical.as_ref() == end.as_slice() => Some(resource),
        _ => None,
    }
}
