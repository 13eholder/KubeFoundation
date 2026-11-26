use serde::{Deserialize, Serialize};

use super::{Layout, VALUE_CODEC};
use crate::Error;

pub(crate) const SCHEMA_VERSION: u64 = 14;

pub(crate) const LEADER_EPOCH_RECORD_LEN: usize = 33;
pub(crate) const LEADER_HEARTBEAT_RECORD_LEN: usize = 16;

pub(crate) const LEADER_STATE_VACANT: u8 = 0;
pub(crate) const LEADER_STATE_ACTIVE: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Meta {
    Schema,
    Base,
    CompactRevision,
    LeaderEpoch,
    LeaderHeartbeat,
}

impl Meta {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Schema => "schema",
            Self::Base => "base",
            Self::CompactRevision => "compact_revision",
            Self::LeaderEpoch => "leader_epoch",
            Self::LeaderHeartbeat => "leader_heartbeat",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LeaderEpochRecord {
    pub(crate) epoch: u64,
    pub(crate) owner: [u8; 16],
    pub(crate) lease_ms: u64,
    pub(crate) state: u8,
}

impl LeaderEpochRecord {
    pub(crate) fn encode(&self) -> [u8; LEADER_EPOCH_RECORD_LEN] {
        let mut bytes = [0; LEADER_EPOCH_RECORD_LEN];
        bincode::serde::encode_into_slice(self, &mut bytes, VALUE_CODEC)
            .expect("leader epoch record fits LEADER_EPOCH_RECORD_LEN");
        bytes
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        if bytes.len() != LEADER_EPOCH_RECORD_LEN {
            return Err(Error::data_loss("bad leader epoch record length", key));
        }
        let (record, _): (Self, _) = bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map_err(|_| Error::data_loss("bad leader epoch record", key))?;
        if record.state != LEADER_STATE_VACANT && record.state != LEADER_STATE_ACTIVE {
            return Err(Error::data_loss("bad leader state", key));
        }
        Ok(record)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LeaderHeartbeatRecord {
    pub(crate) epoch: u64,
    pub(crate) seq: u64,
}

impl LeaderHeartbeatRecord {
    pub(crate) fn encode(&self) -> [u8; LEADER_HEARTBEAT_RECORD_LEN] {
        let mut bytes = [0; LEADER_HEARTBEAT_RECORD_LEN];
        bincode::serde::encode_into_slice(self, &mut bytes, VALUE_CODEC)
            .expect("leader heartbeat record fits LEADER_HEARTBEAT_RECORD_LEN");
        bytes
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        if bytes.len() != LEADER_HEARTBEAT_RECORD_LEN {
            return Err(Error::data_loss("bad leader heartbeat record length", key));
        }
        bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map(|(record, _)| record)
            .map_err(|_| Error::data_loss("bad leader heartbeat record", key))
    }
}

impl Layout {
    pub(crate) fn pack_meta_key(&self, name: Meta) -> Vec<u8> {
        self.meta.pack(&(name.name(),))
    }
}
