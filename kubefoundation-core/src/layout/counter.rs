use super::Layout;

const COUNTER_KIND: i64 = 4;

impl Layout {
    pub(crate) fn pack_counter_key(&self, prefix: &str) -> Vec<u8> {
        self.counter.pack(&(COUNTER_KIND, prefix))
    }
}
