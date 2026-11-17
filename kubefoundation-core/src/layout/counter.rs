use super::Layout;

const COUNTER_KIND: i64 = 4;
pub(crate) const REGISTRY_PREFIX: &[u8] = b"/registry/";

pub(crate) fn valid_counter_prefix(prefix: &str) -> bool {
    !prefix.is_empty() && prefix.is_ascii() && !prefix.split('/').any(str::is_empty)
}

pub(crate) fn counter_prefix_parent(key: &[u8]) -> Option<&str> {
    let rest = std::str::from_utf8(key.strip_prefix(REGISTRY_PREFIX)?).ok()?;
    let (parent, name) = rest.rsplit_once('/')?;
    (!name.is_empty() && valid_counter_prefix(parent)).then_some(parent)
}

impl Layout {
    pub(crate) fn pack_counter_key(&self, prefix: &str) -> Vec<u8> {
        self.counter.pack(&(COUNTER_KIND, prefix))
    }
}
