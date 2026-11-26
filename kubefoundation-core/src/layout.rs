mod change;
mod counter;
mod latest;
mod lease;
mod meta;
mod value;

pub(crate) use change::{CHANGE_BUCKETS, ChangeRecord, OP_DELETE, OP_PUT, change_bucket};
use foundationdb::tuple::Subspace;
pub(crate) use latest::LatestRecord;
#[cfg(test)]
pub(crate) use lease::LEASE_RECORD_LEN;
pub(crate) use lease::{LEASE_REVOKING_EXPIRY_MS, LeaseRecord};
#[cfg(test)]
pub(crate) use meta::{LEADER_EPOCH_RECORD_LEN, LEADER_HEARTBEAT_RECORD_LEN};
pub(crate) use meta::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, LeaderEpochRecord, LeaderHeartbeatRecord, Meta,
    SCHEMA_VERSION,
};
#[cfg(all(test, feature = "fdb-tests"))]
pub(crate) use value::VALUE_HEADER_LEN;
pub(crate) use value::{CHUNK_SIZE, ValueHeader};

use crate::Error;
use crate::rev::CommitVersion;

const SUB_LATEST: i64 = 1;
const SUB_VALUE: i64 = 2;
const SUB_CHANGE: i64 = 3;
const SUB_COUNTER: i64 = 4;
const SUB_META: i64 = 5;
const SUB_LEASE: i64 = 6;

const VERSIONSTAMP_USER_VERSION: u16 = 0;

const VALUE_CODEC: bincode::config::Configuration<
    bincode::config::LittleEndian,
    bincode::config::Fixint,
    bincode::config::NoLimit,
> = bincode::config::standard().with_fixed_int_encoding();

pub(crate) fn encode_i64(value: i64) -> [u8; 8] {
    value.to_le_bytes()
}

pub(crate) fn decode_i64(bytes: &[u8], key: &[u8]) -> Result<i64, Error> {
    let raw: [u8; 8] = bytes
        .try_into()
        .map_err(|_| Error::data_loss("bad i64", key))?;
    Ok(i64::from_le_bytes(raw))
}

pub(crate) fn encode_u64(value: u64) -> [u8; 8] {
    value.to_le_bytes()
}

pub(crate) fn decode_u64(bytes: &[u8], key: &[u8]) -> Result<u64, Error> {
    let raw: [u8; 8] = bytes
        .try_into()
        .map_err(|_| Error::data_loss("bad u64", key))?;
    Ok(u64::from_le_bytes(raw))
}

#[derive(Debug, Clone)]
pub(crate) struct Layout {
    root: Subspace,
    latest: Subspace,
    value: Subspace,
    change: Subspace,
    counter: Subspace,
    meta: Subspace,
    lease: Subspace,
}

impl Layout {
    pub(crate) fn new(cluster_id: u64) -> Self {
        let root = Subspace::from(cluster_id);
        Self {
            latest: root.subspace(&(SUB_LATEST,)),
            value: root.subspace(&(SUB_VALUE,)),
            change: root.subspace(&(SUB_CHANGE,)),
            counter: root.subspace(&(SUB_COUNTER,)),
            meta: root.subspace(&(SUB_META,)),
            lease: root.subspace(&(SUB_LEASE,)),
            root,
        }
    }

    pub(crate) fn cluster_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.root.range()
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Layout {
    pub(crate) fn change_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.change.range()
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct KeyValueMeta {
    pub(crate) commit: CommitVersion,
    pub(crate) mod_rev: i64,
    pub(crate) create_rev: i64,
    pub(crate) version: i64,
    pub(crate) raw_len: u32,
    pub(crate) chunks: u16,
    pub(crate) lease: i64,
}

#[cfg(test)]
#[path = "../tests/unit/layout.rs"]
mod tests;
