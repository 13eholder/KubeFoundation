// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use serde::{Deserialize, Serialize};

use super::{Layout, decode_fixed, encode_fixed};
use crate::Error;

/// On-disk layout schema version verified at cluster bootstrap; bump on any breaking key or record change.
pub(crate) const SCHEMA_VERSION: u64 = 22;
/// Number of `SUB_META` write-barrier slots hashed by `fnv1a32(key) % 64` to fence unknown commits.
pub(crate) const WRITE_BARRIER_SLOTS: u8 = 64;
const WRITE_BARRIER_PREFIX: &str = "write_barrier";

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

/// Fixed 33-byte active-standby leadership record stored at [`Meta::LeaderEpoch`].
///
/// Writers read this key non-snapshot to fence stale leaders via FDB read conflicts;
/// readers verify it with a zero-conflict snapshot read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LeaderEpochRecord {
    pub(crate) epoch: u64,
    pub(crate) owner: [u8; 16],
    pub(crate) lease_ms: u64,
    pub(crate) state: u8,
}

impl LeaderEpochRecord {
    pub(crate) fn encode(&self) -> [u8; LEADER_EPOCH_RECORD_LEN] {
        encode_fixed(self)
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        let record =
            decode_fixed::<Self, LEADER_EPOCH_RECORD_LEN>(bytes, key, "bad leader epoch record")?;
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
        encode_fixed(self)
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        decode_fixed::<Self, LEADER_HEARTBEAT_RECORD_LEN>(bytes, key, "bad leader heartbeat record")
    }
}

impl Layout {
    pub(crate) fn pack_meta_key(&self, name: Meta) -> Vec<u8> {
        self.meta.pack(&(name.name(),))
    }

    pub(crate) fn leader_epoch_key(&self) -> &[u8] {
        &self.leader_epoch_key
    }

    pub(crate) fn leader_heartbeat_key(&self) -> &[u8] {
        &self.leader_heartbeat_key
    }

    pub(crate) fn pack_write_barrier_key(&self, slot: u8) -> Vec<u8> {
        debug_assert!(slot < WRITE_BARRIER_SLOTS);
        self.meta.pack(&(WRITE_BARRIER_PREFIX, i64::from(slot)))
    }

    pub(crate) fn write_barrier_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.meta.subspace(&(WRITE_BARRIER_PREFIX,)).range()
    }
}
