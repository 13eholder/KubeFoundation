use super::Layout;

pub(crate) const REQUEST_RECEIPT_LEN: usize = 10;

impl Layout {
    pub(crate) fn pack_receipt_key(&self, epoch: u64, seq: u64) -> Vec<u8> {
        self.receipt.pack(&(epoch, seq))
    }

    pub(crate) fn receipt_clear_range(&self, epoch: u64, safe_seq: u64) -> (Vec<u8>, Vec<u8>) {
        (
            self.receipt.range().0,
            self.receipt.pack(&(epoch, safe_seq)),
        )
    }
}
