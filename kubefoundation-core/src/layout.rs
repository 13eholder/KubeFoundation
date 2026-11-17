mod change;
mod counter;
mod latest;
pub(crate) mod lease;
pub(crate) mod meta;
mod request;
pub(crate) mod value;

use bytes::{Buf, Bytes};
use foundationdb::tuple::Subspace;

pub(crate) use change::{CHANGE_BUCKETS, ChangeRecord, OP_DELETE, OP_PUT, change_bucket, fnv1a32};
pub(crate) use counter::{REGISTRY_PREFIX, counter_prefix_parent, valid_counter_prefix};
pub(crate) use latest::LatestRecord;
pub(crate) use lease::LeaseRecord;
pub(crate) use meta::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, LeaderEpochRecord, LeaderHeartbeatRecord, Meta,
    SCHEMA_VERSION,
};
pub(crate) use request::{REQUEST_KIND_CAS, REQUEST_KIND_GRANT, REQUEST_RECEIPT_LEN};
pub(crate) use value::{CHUNK_SIZE, ValueHeader};

use crate::Error;
use crate::rev::CommitVersion;

const SUB_LATEST: i64 = 1;
const SUB_VALUE: i64 = 2;
const SUB_CHANGE: i64 = 3;
const SUB_COUNTER: i64 = 4;
const SUB_META: i64 = 5;
const SUB_LEASE: i64 = 6;
const SUB_REQ: i64 = 7;

const VERSIONSTAMP_USER_VERSION: u16 = 0;

const VALUE_CODEC: bincode::config::Configuration<
    bincode::config::LittleEndian,
    bincode::config::Fixint,
    bincode::config::NoLimit,
> = bincode::config::standard().with_fixed_int_encoding();

pub(crate) fn continue_key(key: &[u8]) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    Bytes::from(next)
}

pub(crate) fn encode_i64(value: i64) -> [u8; 8] {
    value.to_le_bytes()
}

pub(crate) fn decode_i64(bytes: &[u8]) -> Result<i64, Error> {
    let mut buf = bytes;
    buf.try_get_i64_le()
        .map_err(|_| Error::data_loss("bad i64", b""))
}

pub(crate) fn encode_u64(value: u64) -> [u8; 8] {
    value.to_le_bytes()
}

#[derive(Debug, Clone)]
pub(crate) struct Layout {
    latest: Subspace,
    value: Subspace,
    pub(crate) change: Subspace,
    counter: Subspace,
    meta: Subspace,
    pub(crate) lease: Subspace,
    request: Subspace,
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
            request: root.subspace(&(SUB_REQ,)),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct KeyValueMeta {
    pub(crate) commit: CommitVersion,
    pub(crate) mod_rev: i64,
    pub(crate) create_rev: i64,
    pub(crate) version: i64,
    pub(crate) raw_len: u32,
    pub(crate) lease: i64,
}
