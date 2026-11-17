use super::Layout;

pub(crate) const SCHEMA_VERSION: u64 = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Meta {
    Schema,
    Base,
    CompactRevision,
    MemberId,
}

impl Meta {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Schema => "schema",
            Self::Base => "base",
            Self::CompactRevision => "compact_revision",
            Self::MemberId => "member_id",
        }
    }
}

impl Layout {
    pub(crate) fn pack_meta_key(&self, name: Meta) -> Vec<u8> {
        self.meta.pack(&(name.name(),))
    }
}
