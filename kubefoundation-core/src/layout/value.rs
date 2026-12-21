// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use foundationdb::tuple::Versionstamp;
use serde::{Deserialize, Serialize};

use super::{
    KeyValueMeta, Layout, VERSIONSTAMP_USER_VERSION, decode_fixed, encode_fixed, unpack_vs10,
};
use crate::Error;
use crate::rev::CommitVersion;

pub(crate) const VALUE_HEADER_LEN: usize = 30;
pub(crate) const CHUNK_SIZE: usize = 65_024;

impl Layout {
    /// Packs an incomplete versionstamped `SUB_VALUE` key `(key, vs, -chunk)`.
    ///
    /// Negating `chunk` orders chunk `0` (which carries [`ValueHeader`]) last within a version
    /// so reverse scans for historical reads land on chunk `0` directly.
    pub(crate) fn pack_value_versionstamped_key(&self, key: &[u8], chunk: u16) -> Vec<u8> {
        self.value.pack_with_versionstamp(&(
            key,
            &Versionstamp::incomplete(VERSIONSTAMP_USER_VERSION),
            -i64::from(chunk),
        ))
    }

    pub(crate) fn pack_value_key(
        &self,
        key: &[u8],
        commit_version: CommitVersion,
        chunk: u16,
    ) -> Vec<u8> {
        let versionstamp =
            Versionstamp::complete(*commit_version.as_vs10(), VERSIONSTAMP_USER_VERSION);
        self.value.pack(&(key, versionstamp, -i64::from(chunk)))
    }

    pub(crate) fn unpack_value_key(
        &self,
        key: &[u8],
    ) -> Result<(Bytes, CommitVersion, u16), Error> {
        let (raw_key, versionstamp, chunk) = self
            .value
            .unpack::<(Vec<u8>, Versionstamp, i64)>(key)
            .map_err(|_| Error::data_loss("unparsable value key", key))?;
        let (commit, user_version) = unpack_vs10(&versionstamp);
        if user_version != VERSIONSTAMP_USER_VERSION {
            return Err(Error::data_loss("bad value versionstamp", key));
        }
        if !(-i64::from(u16::MAX)..=0).contains(&chunk) {
            return Err(Error::data_loss("invalid value chunk index", key));
        }
        Ok((Bytes::from(raw_key), commit, (-chunk) as u16))
    }

    pub(crate) fn value_range(&self, key: &[u8]) -> (Vec<u8>, Vec<u8>) {
        self.value.subspace(&(key,)).range()
    }

    pub(crate) fn value_version_range(
        &self,
        key: &[u8],
        commit_version: CommitVersion,
    ) -> (Vec<u8>, Vec<u8>) {
        let versionstamp =
            Versionstamp::complete(*commit_version.as_vs10(), VERSIONSTAMP_USER_VERSION);
        self.value.subspace(&(key, versionstamp)).range()
    }
}

/// Fixed 30-byte metadata header stored in [`super::LatestRecord`] and prepended to `SUB_VALUE` chunk `0`.
///
/// # Invariants
/// - Tombstone: `version == 0` requires `chunks == 0`, `raw_len == 0`, `create_rev == 0`, and `lease == 0`.
/// - First live version: `version == 1` stores `create_rev == 0` on disk because the commit revision
///   is unknown before FDB stamps the transaction; [`ValueHeader::view`] resolves it to `mod_rev`.
/// - Subsequent versions: `version > 1` requires `create_rev > 0`.
/// - Chunking: `chunks == 0` iff `raw_len == 0`; otherwise `chunks == raw_len.div_ceil(CHUNK_SIZE)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ValueHeader {
    pub(crate) chunks: u16,
    pub(crate) raw_len: u32,
    pub(crate) create_rev: i64,
    pub(crate) version: i64,
    pub(crate) lease: i64,
}

impl ValueHeader {
    pub(crate) fn encode(&self) -> [u8; VALUE_HEADER_LEN] {
        encode_fixed(self)
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        decode_fixed::<Self, VALUE_HEADER_LEN>(bytes, key, "bad value header")
    }

    pub(crate) fn encode_chunk0(&self, first_chunk: &[u8]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(VALUE_HEADER_LEN + first_chunk.len());
        buf.extend_from_slice(&self.encode());
        buf.extend_from_slice(first_chunk);
        buf
    }

    pub(crate) fn decode_chunk0<'a>(
        bytes: &'a [u8],
        key: &[u8],
    ) -> Result<(Self, &'a [u8]), Error> {
        if bytes.len() < VALUE_HEADER_LEN {
            return Err(Error::data_loss("bad value header", key));
        }
        let header = Self::decode(&bytes[..VALUE_HEADER_LEN], key)?;
        let payload = &bytes[VALUE_HEADER_LEN..];
        header.validate_chunk0(payload.len(), key)?;
        Ok((header, payload))
    }

    pub(crate) fn validate(&self, key: &[u8]) -> Result<(), Error> {
        if self.version < 0 {
            return Err(Error::data_loss("bad value header version", key));
        }
        if self.version == 0 {
            if self.chunks != 0 || self.raw_len != 0 || self.create_rev != 0 || self.lease != 0 {
                return Err(Error::data_loss("bad tombstone value header", key));
            }
            return Ok(());
        }
        if self.lease < 0
            || (self.version == 1 && self.create_rev != 0)
            || (self.version > 1 && self.create_rev <= 0)
        {
            return Err(Error::data_loss("bad value header metadata", key));
        }
        let raw_len = self.raw_len as usize;
        if self.chunks == 0 {
            if raw_len != 0 {
                return Err(Error::data_loss("bad value chunk count", key));
            }
            return Ok(());
        }
        if raw_len == 0 || (self.chunks as usize) != raw_len.div_ceil(CHUNK_SIZE) {
            return Err(Error::data_loss("bad value chunk count", key));
        }
        Ok(())
    }

    pub(crate) fn validate_chunk0(&self, payload_len: usize, key: &[u8]) -> Result<(), Error> {
        self.validate(key)?;
        let expected_first = (self.raw_len as usize).min(CHUNK_SIZE);
        if payload_len != expected_first {
            return Err(Error::data_loss("invalid chunk length", key));
        }
        Ok(())
    }

    pub(crate) fn tombstone() -> Self {
        Self {
            chunks: 0,
            raw_len: 0,
            create_rev: 0,
            version: 0,
            lease: 0,
        }
    }

    pub(crate) fn view(&self, commit: CommitVersion, mod_rev: i64) -> Option<KeyValueMeta> {
        if self.version == 0 {
            return None;
        }
        Some(KeyValueMeta {
            commit,
            mod_rev,
            create_rev: if self.version == 1 {
                mod_rev
            } else {
                self.create_rev
            },
            version: self.version,
            raw_len: self.raw_len,
            chunks: self.chunks,
            lease: self.lease,
        })
    }
}
