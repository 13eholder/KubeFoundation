use super::Layout;

impl Layout {
    pub(crate) fn pack_counter_key(&self, prefix: &str) -> Vec<u8> {
        self.counter.pack(&(prefix,))
    }
}
