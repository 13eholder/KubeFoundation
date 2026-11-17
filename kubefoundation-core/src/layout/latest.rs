use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::{KeyValueMeta, Layout, VALUE_CODEC};
use crate::Error;
use crate::rev::CommitVersion;

const LATEST_RECORD_LEN: usize = 40;
const LATEST_VERSIONSTAMP_OFFSET: u32 = 2;

impl Layout {
    pub(crate) fn unpack_latest_key(&self, key: &[u8]) -> Result<Bytes, Error> {
        self.latest
            .unpack::<(Vec<u8>,)>(key)
            .map(|(k,)| Bytes::from(k))
            .map_err(|_| Error::data_loss("unparsable latest key", &[]))
    }

    pub(crate) fn pack_latest_key(&self, key: &[u8]) -> Vec<u8> {
        self.latest.pack(&(key,))
    }

    pub(crate) fn latest_range(&self, start: &[u8], end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
        let begin = self.latest.pack(&(start,));
        let stop = match end {
            Some(e) => self.latest.pack(&(e,)),
            None => self.latest.range().1,
        };
        (begin, stop)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LatestRecord {
    pub(crate) tombstone: bool,
    pub(crate) create_self: bool,
    pub(crate) mod_commit: CommitVersion,
    pub(crate) create_rev: i64,
    pub(crate) version: i64,
    pub(crate) lease: i64,
    pub(crate) raw_len: u32,
}

impl LatestRecord {
    pub(crate) fn encode(&self) -> [u8; LATEST_RECORD_LEN] {
        let mut b = [0u8; LATEST_RECORD_LEN];
        bincode::serde::encode_into_slice(self, &mut b, VALUE_CODEC)
            .expect("latest record fits LATEST_RECORD_LEN");
        b
    }

    pub(crate) fn encode_versionstamped(&self) -> Vec<u8> {
        let mut record = self.clone();
        record.mod_commit = CommitVersion::PLACEHOLDER;
        let mut b = record.encode().to_vec();
        b.extend_from_slice(&LATEST_VERSIONSTAMP_OFFSET.to_le_bytes());
        b
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map(|(record, _)| record)
            .map_err(|_| Error::data_loss("bad latest record", &[]))
    }

    pub(crate) fn view(&self, mod_rev: i64) -> Option<KeyValueMeta> {
        if self.tombstone {
            return None;
        }
        Some(KeyValueMeta {
            commit: self.mod_commit,
            mod_rev,
            create_rev: if self.create_self {
                mod_rev
            } else {
                self.create_rev
            },
            version: self.version,
            raw_len: self.raw_len,
            lease: self.lease,
        })
    }
}
