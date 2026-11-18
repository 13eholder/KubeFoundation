use bytes::Bytes;
use foundationdb::tuple::Versionstamp;
use serde::{Deserialize, Serialize};

use super::{KeyValueMeta, Layout, VALUE_CODEC, VERSIONSTAMP_USER_VERSION};
use crate::Error;
use crate::rev::CommitVersion;

pub(crate) const VALUE_HEADER_LEN: usize = 31;
pub(crate) const CHUNK_SIZE: usize = 1024;

impl Layout {
    pub(crate) fn pack_value_versionstamped_key(&self, key: &[u8], chunk: i64) -> Vec<u8> {
        self.value.pack_with_versionstamp(&(
            key,
            &Versionstamp::incomplete(VERSIONSTAMP_USER_VERSION),
            chunk,
        ))
    }

    pub(crate) fn pack_value_key(
        &self,
        key: &[u8],
        commit_version: CommitVersion,
        chunk: i64,
    ) -> Vec<u8> {
        let versionstamp =
            Versionstamp::complete(*commit_version.as_vs10(), VERSIONSTAMP_USER_VERSION);
        self.value.pack(&(key, versionstamp, chunk))
    }

    pub(crate) fn unpack_value_key(
        &self,
        key: &[u8],
    ) -> Result<(Bytes, CommitVersion, i64), Error> {
        let (k, versionstamp, chunk) = self
            .value
            .unpack::<(Vec<u8>, Versionstamp, i64)>(key)
            .map_err(|_| Error::data_loss("unparsable value key", &[]))?;
        let mut vs10 = [0u8; 10];
        vs10.copy_from_slice(versionstamp.transaction_version());
        Ok((Bytes::from(k), CommitVersion::from_vs10(&vs10), chunk))
    }

    pub(crate) fn value_range(&self, key: &[u8]) -> (Vec<u8>, Vec<u8>) {
        self.value.subspace(&(key,)).range()
    }

    pub(crate) fn value_version_range(
        &self,
        key: &[u8],
        commit_version: CommitVersion,
    ) -> (Vec<u8>, Vec<u8>) {
        self.value_chunks_range(key, commit_version, 0)
    }

    pub(crate) fn value_chunks_range(
        &self,
        key: &[u8],
        commit_version: CommitVersion,
        chunk: i64,
    ) -> (Vec<u8>, Vec<u8>) {
        let versionstamp =
            Versionstamp::complete(*commit_version.as_vs10(), VERSIONSTAMP_USER_VERSION);
        (
            self.value.pack(&(key, versionstamp.clone(), chunk)),
            self.value.subspace(&(key, versionstamp)).range().1,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ValueHeader {
    pub(crate) chunks: u16,
    pub(crate) raw_len: u32,
    pub(crate) create_self: bool,
    pub(crate) create_rev: i64,
    pub(crate) version: i64,
    pub(crate) lease: i64,
}

impl ValueHeader {
    pub(crate) fn encode(&self) -> [u8; VALUE_HEADER_LEN] {
        let mut b = [0u8; VALUE_HEADER_LEN];
        bincode::serde::encode_into_slice(self, &mut b, VALUE_CODEC)
            .expect("value header fits VALUE_HEADER_LEN");
        b
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map(|(record, _)| record)
            .map_err(|_| Error::data_loss("bad value header", &[]))
    }

    pub(crate) fn tombstone() -> Self {
        Self {
            chunks: 0,
            raw_len: 0,
            create_self: false,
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
            create_rev: if self.create_self {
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
