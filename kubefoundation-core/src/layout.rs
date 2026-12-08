mod change;
mod counter;
mod latest;
mod lease;
mod meta;
mod value;

pub(crate) use change::{ChangeRecord, OP_DELETE, OP_PUT};
use foundationdb::tuple::{Subspace, Versionstamp};
pub(crate) use latest::LatestRecord;
pub(crate) use lease::{LEASE_REVOKING_EXPIRY_MS, LeaseRecord};
pub(crate) use meta::{
    LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, LeaderEpochRecord, LeaderHeartbeatRecord, Meta,
    SCHEMA_VERSION, WRITE_BARRIER_SLOTS,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
pub(crate) use value::{CHUNK_SIZE, VALUE_HEADER_LEN, ValueHeader};

use crate::Error;
use crate::rev::CommitVersion;

const SUB_LATEST: i64 = 1;
const SUB_VALUE: i64 = 2;
const SUB_CHANGE: i64 = 3;
const SUB_COUNTER: i64 = 4;
const SUB_META: i64 = 5;
const SUB_LEASE: i64 = 6;

const VERSIONSTAMP_USER_VERSION: u16 = 0;
pub(crate) const MAX_KEY_BYTES: usize = 8192;
const MAX_BOUND_BYTES: usize = MAX_KEY_BYTES + 2;

fn encoded_key_len(bytes: &[u8]) -> usize {
    let nul_bytes = bytes.iter().filter(|&&b| b == 0).count();
    bytes.len().saturating_add(nul_bytes)
}

pub(crate) fn check_key_len(key: &[u8]) -> Result<(), Error> {
    if encoded_key_len(key) > MAX_KEY_BYTES {
        return Err(Error::Invalid("key is too large"));
    }
    Ok(())
}

pub(crate) fn check_bound_len(bound: &[u8]) -> Result<(), Error> {
    if encoded_key_len(bound) > MAX_BOUND_BYTES {
        return Err(Error::Invalid("key is too large"));
    }
    Ok(())
}

pub(crate) fn estimate_put_tx_bytes(key: &[u8], value_len: usize) -> usize {
    let ekey = encoded_key_len(key).saturating_add(64);
    let chunks = value_len.div_ceil(CHUNK_SIZE).max(1);
    let per_chunk = ekey.saturating_mul(3).saturating_add(128);
    let fixed = ekey.saturating_mul(12).saturating_add(4096);
    chunks
        .saturating_mul(per_chunk)
        .saturating_add(value_len)
        .saturating_add(fixed)
}

const VALUE_CODEC: bincode::config::Configuration<
    bincode::config::LittleEndian,
    bincode::config::Fixint,
    bincode::config::NoLimit,
> = bincode::config::standard().with_fixed_int_encoding();

fn encode_fixed<T: Serialize, const N: usize>(value: &T) -> [u8; N] {
    let mut buf = [0u8; N];
    let used = bincode::serde::encode_into_slice(value, &mut buf, VALUE_CODEC)
        .expect("fixed record fits buffer");
    debug_assert_eq!(used, N);
    buf
}

fn decode_fixed<T: DeserializeOwned, const N: usize>(
    bytes: &[u8],
    key: &[u8],
    ctx: &str,
) -> Result<T, Error> {
    if bytes.len() != N {
        return Err(Error::data_loss(ctx, key));
    }
    let (record, used): (T, usize) = bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
        .map_err(|_| Error::data_loss(ctx, key))?;
    if used != N {
        return Err(Error::data_loss(ctx, key));
    }
    Ok(record)
}

fn unpack_vs10(vs: &Versionstamp) -> (CommitVersion, u16) {
    let raw: [u8; 10] = vs
        .transaction_version()
        .try_into()
        .expect("versionstamp is 10 bytes");
    (CommitVersion::from_vs10(&raw), vs.user_version())
}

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
