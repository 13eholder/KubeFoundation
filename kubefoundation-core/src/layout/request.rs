use super::Layout;

pub(crate) const REQUEST_RECEIPT_LEN: usize = 10;
pub(crate) const REQUEST_KIND_GRANT: i64 = 1;
pub(crate) const REQUEST_KIND_CAS: i64 = 2;

impl Layout {
    pub(crate) fn pack_req_key(&self, kind: i64, epoch: u64, seq: u64) -> Vec<u8> {
        self.request.pack(&(kind, epoch, seq))
    }

    pub(crate) fn req_clear_range(
        &self,
        kind: i64,
        epoch: u64,
        safe_seq: u64,
    ) -> (Vec<u8>, Vec<u8>) {
        (
            self.request.subspace(&(kind,)).range().0,
            self.request.pack(&(kind, epoch, safe_seq)),
        )
    }
}
