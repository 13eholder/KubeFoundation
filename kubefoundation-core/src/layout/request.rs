use super::Layout;

pub(crate) const REQUEST_RECEIPT_LEN: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub(crate) enum RequestKind {
    Grant = 1,
    Cas = 2,
}

impl Layout {
    pub(crate) fn pack_req_key(&self, kind: RequestKind, member_id: u64, seq: u64) -> Vec<u8> {
        self.request.pack(&(kind as i64, member_id, seq))
    }

    pub(crate) fn req_clear_range(
        &self,
        kind: RequestKind,
        member_id: u64,
        safe_seq: u64,
    ) -> (Vec<u8>, Vec<u8>) {
        (
            self.request.subspace(&(kind as i64,)).range().0,
            self.request.pack(&(kind as i64, member_id, safe_seq)),
        )
    }
}
