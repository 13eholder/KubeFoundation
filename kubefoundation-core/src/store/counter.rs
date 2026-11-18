use crate::Error;
use crate::command::RangeQuery;
use crate::fdb::{MutationType, Tx};
use crate::layout::{Layout, encode_i64};

const REGISTRY_PREFIX: &[u8] = b"/registry/";

fn valid_counter_prefix(prefix: &str) -> bool {
    !prefix.is_empty() && prefix.is_ascii() && !prefix.split('/').any(str::is_empty)
}

fn counter_prefix_parent(key: &[u8]) -> Option<&str> {
    let rest = std::str::from_utf8(key.strip_prefix(REGISTRY_PREFIX)?).ok()?;
    let (parent, name) = rest.rsplit_once('/')?;
    (!name.is_empty() && valid_counter_prefix(parent)).then_some(parent)
}

pub(crate) fn fast_path_counter(query: &RangeQuery) -> Option<&str> {
    if query.revision != 0 || !query.count_only {
        return None;
    }
    let start = query.start.as_ref();
    let end = query.end.as_deref()?;
    let prefix = start.strip_suffix(b"/")?;
    if end.strip_suffix(&[b'/' + 1])? != prefix {
        return None;
    }
    let target = std::str::from_utf8(prefix.strip_prefix(REGISTRY_PREFIX)?).ok()?;
    valid_counter_prefix(target).then_some(target)
}

pub(super) fn counter_add(tx: &Tx, layout: &Layout, key: &[u8], delta: i64) -> Result<(), Error> {
    let Some(parent) = counter_prefix_parent(key) else {
        return Ok(());
    };
    let value = encode_i64(delta);
    for (idx, _) in parent.match_indices('/') {
        let key = layout.pack_counter_key(&parent[..idx]);
        tx.atomic_op(&key, &value, MutationType::Add);
    }
    let key = layout.pack_counter_key(parent);
    tx.atomic_op(&key, &value, MutationType::Add);
    Ok(())
}
