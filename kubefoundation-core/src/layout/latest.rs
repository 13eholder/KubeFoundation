// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::{KeyValueMeta, Layout, ValueHeader, decode_fixed, encode_fixed};
use crate::Error;
use crate::rev::CommitVersion;

pub(crate) const LATEST_RECORD_LEN: usize = 40;
const LATEST_VERSIONSTAMP_OFFSET: u32 = 0;

impl Layout {
    pub(crate) fn unpack_latest_key(&self, key: &[u8]) -> Result<Bytes, Error> {
        self.latest
            .unpack::<(Vec<u8>,)>(key)
            .map(|(k,)| Bytes::from(k))
            .map_err(|_| Error::data_loss("unparsable latest key", key))
    }

    pub(crate) fn pack_latest_key(&self, key: &[u8]) -> Vec<u8> {
        self.latest.pack(&(key,))
    }

    pub(crate) fn latest_range(&self, start: &[u8], end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
        let begin = self.latest.pack(&(start,));
        let stop = match end {
            Some(end) => self.latest.pack(&(end,)),
            None => self.latest.range().1,
        };
        (begin, stop)
    }
}

/// Fixed 40-byte pointer stored in `SUB_LATEST` for a key's newest state.
///
/// A `header.version == 0` record is a tombstone. `mod_commit` sits at byte offset 0 so FDB
/// `SetVersionstampedValue` fills it atomically on commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LatestRecord {
    pub(crate) mod_commit: CommitVersion,
    pub(crate) header: ValueHeader,
}

impl LatestRecord {
    pub(crate) fn is_tombstone(&self) -> bool {
        self.header.version == 0
    }

    pub(crate) fn encode(&self) -> [u8; LATEST_RECORD_LEN] {
        encode_fixed(self)
    }

    /// Encodes a 44-byte `SetVersionstampedValue` payload with the 4-byte little-endian offset (`0`) appended.
    pub(crate) fn encode_versionstamped(header: ValueHeader) -> [u8; LATEST_RECORD_LEN + 4] {
        let record = Self {
            mod_commit: CommitVersion::PLACEHOLDER,
            header,
        };
        let mut buf = [0; LATEST_RECORD_LEN + 4];
        buf[..LATEST_RECORD_LEN].copy_from_slice(&record.encode());
        buf[LATEST_RECORD_LEN..].copy_from_slice(&LATEST_VERSIONSTAMP_OFFSET.to_le_bytes());
        buf
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        let record = decode_fixed::<Self, LATEST_RECORD_LEN>(bytes, key, "bad latest record")?;
        if record.mod_commit == CommitVersion::ZERO
            || record.mod_commit == CommitVersion::PLACEHOLDER
        {
            return Err(Error::data_loss("bad latest commit", key));
        }
        record.header.validate(key)?;
        Ok(record)
    }

    pub(crate) fn view(&self, mod_rev: i64) -> Option<KeyValueMeta> {
        self.header.view(self.mod_commit, mod_rev)
    }
}
