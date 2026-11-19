use std::sync::Arc;

use super::Lessor;
use super::table::LeaseId;

pub(crate) struct AttachGuard {
    lessor: Option<Arc<Lessor>>,
    id: LeaseId,
}

impl AttachGuard {
    pub(super) fn empty() -> Self {
        Self {
            lessor: None,
            id: 0,
        }
    }

    pub(super) fn new(lessor: Arc<Lessor>, id: LeaseId) -> Self {
        Self {
            lessor: Some(lessor),
            id,
        }
    }
}

impl Drop for AttachGuard {
    fn drop(&mut self) {
        if let Some(lessor) = self.lessor.take() {
            lessor.detach(self.id);
        }
    }
}
