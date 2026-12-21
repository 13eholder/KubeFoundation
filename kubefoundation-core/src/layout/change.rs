// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use foundationdb::tuple::Versionstamp;
use serde::{Deserialize, Serialize};

use super::{Layout, VALUE_CODEC, VERSIONSTAMP_USER_VERSION, unpack_vs10};
use crate::Error;
use crate::rev::CommitVersion;

pub(crate) const OP_PUT: u8 = 1;
pub(crate) const OP_DELETE: u8 = 2;

impl Layout {
    pub(crate) fn pack_change_versionstamped_key(&self, user_version: u16) -> Vec<u8> {
        self.change
            .pack_with_versionstamp(&(&Versionstamp::incomplete(user_version),))
    }

    pub(crate) fn change_commit_end(&self, commit: CommitVersion) -> Vec<u8> {
        let end = Versionstamp::complete(*commit.as_vs10(), u16::MAX);
        self.change.subspace(&(end,)).range().1
    }

    pub(crate) fn change_commit_range(
        &self,
        start: CommitVersion,
        end: CommitVersion,
    ) -> (Vec<u8>, Vec<u8>) {
        let begin = Versionstamp::complete(*start.as_vs10(), VERSIONSTAMP_USER_VERSION);
        (self.change.pack(&(begin,)), self.change_commit_end(end))
    }

    pub(crate) fn change_compact_range(&self, end: CommitVersion) -> (Vec<u8>, Vec<u8>) {
        let end = Versionstamp::complete(*end.as_vs10(), VERSIONSTAMP_USER_VERSION);
        (self.change.range().0, self.change.pack(&(end,)))
    }

    pub(crate) fn unpack_change_key(&self, key: &[u8]) -> Result<(CommitVersion, u16), Error> {
        let (versionstamp,) = self
            .change
            .unpack::<(Versionstamp,)>(key)
            .map_err(|_| Error::data_loss("bad change key", key))?;
        Ok(unpack_vs10(&versionstamp))
    }
}

/// Global ordered change-log entry stored in `SUB_CHANGE` at `(Versionstamp,)`.
///
/// The versionstamp's `user_version` (`0..=u16::MAX`) orders multiple events within a
/// single transaction.
///
/// # Invariants
/// - `op` is [`OP_PUT`] or [`OP_DELETE`] and `key` is non-empty.
/// - [`OP_DELETE`] requires `value_len == 0` and `prev_commit != CommitVersion::ZERO`.
/// - `prev_commit == CommitVersion::ZERO` requires `prev_value_len == 0`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ChangeRecord {
    pub(crate) op: u8,
    pub(crate) prev_commit: CommitVersion,
    pub(crate) value_len: u32,
    pub(crate) prev_value_len: u32,
    pub(crate) key: Bytes,
}

impl ChangeRecord {
    // Fixed bincode overhead excluding `key` bytes (1 op + 10 prev_commit + 4 value_len + 4 prev_value_len + 8 key len).
    pub(crate) const FIXED_BYTES: usize = 27;

    pub(crate) fn encode(&self) -> Vec<u8> {
        bincode::serde::encode_to_vec(self, VALUE_CODEC).expect("change record encode")
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        let (record, used): (Self, usize) =
            bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
                .map_err(|_| Error::data_loss("bad change record", key))?;
        if used != bytes.len()
            || !matches!(record.op, OP_PUT | OP_DELETE)
            || record.key.is_empty()
            || (record.op == OP_DELETE
                && (record.value_len != 0 || record.prev_commit == CommitVersion::ZERO))
            || (record.prev_commit == CommitVersion::ZERO && record.prev_value_len != 0)
        {
            return Err(Error::data_loss("bad change record", key));
        }
        Ok(record)
    }

    pub(crate) fn prev_value_len(&self) -> Option<usize> {
        (self.prev_commit != CommitVersion::ZERO).then_some(self.prev_value_len as usize)
    }
}
