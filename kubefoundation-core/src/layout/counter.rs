use super::Layout;
use crate::Error;

impl Layout {
    pub(crate) fn pack_counter_key(&self, prefix: &str) -> Vec<u8> {
        self.counter.pack(&(prefix,))
    }

    pub(crate) fn unpack_counter_key(&self, key: &[u8]) -> Result<String, Error> {
        let (prefix,) = self
            .counter
            .unpack::<(String,)>(key)
            .map_err(|_| Error::data_loss("unparsable counter key", key))?;
        Ok(prefix)
    }

    pub(crate) fn counter_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.counter.range()
    }
}
