use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::{KeyValueMeta, Layout, ValueHeader, decode_fixed, encode_fixed};
use crate::Error;
use crate::rev::CommitVersion;

pub(crate) const LATEST_MAX_BYTES: usize = 8192;
pub(crate) const LATEST_HEADER_LEN: usize = 46;
pub(crate) const LATEST_INLINE_MAX_BYTES: usize = LATEST_MAX_BYTES - LATEST_HEADER_LEN;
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LatestHeader {
    mod_commit: CommitVersion,
    header: ValueHeader,
    inline: bool,
    inline_len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LatestRecord {
    pub(crate) mod_commit: CommitVersion,
    pub(crate) header: ValueHeader,
    pub(crate) inline_value: Option<Bytes>,
}

impl LatestRecord {
    pub(crate) fn from_write(header: ValueHeader, value: Option<&Bytes>) -> Self {
        let inline_value = value
            .filter(|v| header.version != 0 && v.len() <= LATEST_INLINE_MAX_BYTES)
            .cloned();
        Self {
            mod_commit: CommitVersion::PLACEHOLDER,
            header,
            inline_value,
        }
    }

    pub(crate) fn is_tombstone(&self) -> bool {
        self.header.version == 0
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let (inline, inline_len) = match &self.inline_value {
            Some(val) => {
                assert!(self.header.version != 0);
                assert!(val.len() <= LATEST_INLINE_MAX_BYTES);
                assert_eq!(val.len(), self.header.raw_len as usize);
                (true, val.len() as u32)
            }
            None => (false, 0),
        };
        let hdr = LatestHeader {
            mod_commit: self.mod_commit,
            header: self.header.clone(),
            inline,
            inline_len,
        };
        let mut buf = Vec::with_capacity(LATEST_HEADER_LEN + inline_len as usize);
        buf.extend_from_slice(&encode_fixed::<LatestHeader, LATEST_HEADER_LEN>(&hdr));
        if let Some(val) = &self.inline_value {
            buf.extend_from_slice(val);
        }
        buf
    }

    pub(crate) fn encode_versionstamped(&self) -> Vec<u8> {
        let mut record = self.clone();
        record.mod_commit = CommitVersion::PLACEHOLDER;
        let mut buf = record.encode();
        buf.extend_from_slice(&LATEST_VERSIONSTAMP_OFFSET.to_le_bytes());
        buf
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        if bytes.len() < LATEST_HEADER_LEN {
            return Err(Error::data_loss("bad latest record", key));
        }
        let hdr = decode_fixed::<LatestHeader, LATEST_HEADER_LEN>(
            &bytes[..LATEST_HEADER_LEN],
            key,
            "bad latest record",
        )?;
        let inline_len = hdr.inline_len as usize;
        let inline_value = if hdr.inline {
            if hdr.header.version == 0
                || inline_len > LATEST_INLINE_MAX_BYTES
                || inline_len != hdr.header.raw_len as usize
                || bytes.len() != LATEST_HEADER_LEN + inline_len
            {
                return Err(Error::data_loss("bad latest record", key));
            }
            Some(Bytes::copy_from_slice(&bytes[LATEST_HEADER_LEN..]))
        } else {
            if inline_len != 0 || bytes.len() != LATEST_HEADER_LEN {
                return Err(Error::data_loss("bad latest record", key));
            }
            None
        };
        Ok(Self {
            mod_commit: hdr.mod_commit,
            header: hdr.header,
            inline_value,
        })
    }

    pub(crate) fn view(&self, mod_rev: i64) -> Option<KeyValueMeta> {
        self.header.view(self.mod_commit, mod_rev)
    }
}
