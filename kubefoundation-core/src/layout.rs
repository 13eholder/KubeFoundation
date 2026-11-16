use bytes::{Buf, Bytes};
use foundationdb::tuple::{Subspace, Versionstamp};
use serde::{Deserialize, Serialize};

use crate::{CommitVersion, Error};

const SUB_LATEST: i64 = 1;
const SUB_VALUES: i64 = 2;
const SUB_CHANGE: i64 = 3;
const SUB_COUNTER: i64 = 4;
const SUB_META: i64 = 5;
const SUB_LEASE: i64 = 6;
const COUNTER_KIND: i64 = 4;

pub const L_RECORD_LEN: usize = 56;
pub const V_HEADER_LEN: usize = 47;
pub const C_HEADER_LEN: usize = 20;
const REQ_ID_LEN: usize = 16;

const L_VERSIONSTAMP_OFFSET: u32 = 2;

pub const OP_PUT: u8 = 1;
pub(crate) const OP_DELETE: u8 = 2;

pub(crate) const REGISTRY_PREFIX: &[u8] = b"/registry/";
pub(crate) const SCHEMA_VERSION: u64 = 5;

pub(crate) const C_BUCKETS: u32 = 128;

pub(crate) const CHUNK_SIZE: usize = 1024;

const VALUE_CODEC: bincode::config::Configuration<
    bincode::config::LittleEndian,
    bincode::config::Fixint,
    bincode::config::NoLimit,
> = bincode::config::standard().with_fixed_int_encoding();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Meta {
    Schema,
    Base,
    CompactRev,
    MemberId,
}

impl Meta {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Schema => "schema",
            Self::Base => "base",
            Self::CompactRev => "compact_rev",
            Self::MemberId => "member_id",
        }
    }
}

pub fn fnv1a32(data: &[u8]) -> u32 {
    let mut hash: u32 = 0x811C_9DC5;
    for &b in data {
        hash ^= u32::from(b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

pub fn c_bucket(key: &[u8]) -> i64 {
    (fnv1a32(key) % C_BUCKETS) as i64
}

pub fn resource_of(key: &[u8]) -> Option<&str> {
    let rest = key.strip_prefix(REGISTRY_PREFIX)?;
    let idx = rest.iter().position(|&b| b == b'/')?;
    let (first, tail) = rest.split_at(idx);
    let tail = &tail[1..];
    if first.is_empty() {
        return None;
    }
    // 额外判断自定义资源类型
    let resource = if first.contains(&b'.') {
        let idx2 = tail.iter().position(|&b| b == b'/')?;
        let (second, _) = tail.split_at(idx2);
        if second.is_empty() || !second.is_ascii() {
            return None;
        }
        &rest[..idx + 1 + idx2]
    } else {
        first
    };

    std::str::from_utf8(resource).ok()
}

pub fn continue_key(key: &[u8]) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    Bytes::from(next)
}

pub fn encode_i64(value: i64) -> [u8; 8] {
    value.to_le_bytes()
}

pub fn decode_i64(bytes: &[u8]) -> Result<i64, Error> {
    let mut buf = bytes;
    buf.try_get_i64_le()
        .map_err(|_| Error::data_loss("bad i64", b""))
}

pub fn encode_u64(value: u64) -> [u8; 8] {
    value.to_le_bytes()
}

pub fn decode_u64(bytes: &[u8]) -> Result<u64, Error> {
    let mut buf = bytes;
    buf.try_get_u64_le()
        .map_err(|_| Error::data_loss("bad u64", b""))
}

#[derive(Debug, Clone)]
pub struct Layout {
    l: Subspace,
    v: Subspace,
    c: Subspace,
    counter: Subspace,
    m: Subspace,
    lease: Subspace,
}

impl Layout {
    pub fn new(cluster_id: u64) -> Self {
        let root = Subspace::from(cluster_id);
        Self {
            l: root.subspace(&(SUB_LATEST,)),
            v: root.subspace(&(SUB_VALUES,)),
            c: root.subspace(&(SUB_CHANGE,)),
            counter: root.subspace(&(SUB_COUNTER,)),
            m: root.subspace(&(SUB_META,)),
            lease: root.subspace(&(SUB_LEASE,)),
        }
    }

    pub fn unpack_l_key(&self, key: &[u8]) -> Result<Bytes, Error> {
        self.l
            .unpack::<(Vec<u8>,)>(key)
            .map(|(k,)| Bytes::from(k))
            .map_err(|_| Error::data_loss("unparsable L key", &[]))
    }

    pub fn pack_l_key(&self, key: &[u8]) -> Vec<u8> {
        self.l.pack(&(key,))
    }

    pub fn l_range(&self, start: &[u8], end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
        let begin = self.l.pack(&(start,));
        let stop = match end {
            Some(e) => self.l.pack(&(e,)),
            None => self.l.range().1,
        };
        (begin, stop)
    }

    pub fn pack_v_versionstamped_key(&self, key: &[u8], chunk: i64) -> Vec<u8> {
        self.v
            .pack_with_versionstamp(&(key, &Versionstamp::incomplete(0), chunk))
    }

    pub fn pack_v_key(&self, key: &[u8], cv: CommitVersion, chunk: i64) -> Vec<u8> {
        let vs = Versionstamp::complete(*cv.as_vs10(), 0);
        self.v.pack(&(key, vs, chunk))
    }

    pub fn v_range(&self, key: &[u8]) -> (Vec<u8>, Vec<u8>) {
        self.v.subspace(&(key,)).range()
    }

    pub fn v_version_range(&self, key: &[u8], cv: CommitVersion) -> (Vec<u8>, Vec<u8>) {
        self.v_chunks_range(key, cv, 0)
    }

    pub fn v_chunks_range(&self, key: &[u8], cv: CommitVersion, chunk: i64) -> (Vec<u8>, Vec<u8>) {
        let vs = Versionstamp::complete(*cv.as_vs10(), 0);
        (
            self.v.pack(&(key, vs.clone(), chunk)),
            self.v.subspace(&(key, vs)).range().1,
        )
    }

    pub fn pack_c_versionstamped_key(&self, bucket: i64) -> Vec<u8> {
        self.c
            .pack_with_versionstamp(&(bucket, &Versionstamp::incomplete(0)))
    }

    pub fn c_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.c.range()
    }

    pub(crate) fn c_bucket_range(
        &self,
        bucket: i64,
        start: CommitVersion,
        end: CommitVersion,
    ) -> (Vec<u8>, Vec<u8>) {
        let begin = Versionstamp::complete(*start.as_vs10(), 0);
        let end = Versionstamp::complete(*end.as_vs10(), 0);
        (
            self.c.pack(&(bucket, begin)),
            self.c.subspace(&(bucket, end)).range().1,
        )
    }

    pub(crate) fn unpack_c_key(&self, key: &[u8]) -> Result<(i64, CommitVersion), Error> {
        let (bucket, vs) = self
            .c
            .unpack::<(i64, Versionstamp)>(key)
            .map_err(|_| Error::data_loss("bad C key", key))?;
        if !(0..C_BUCKETS as i64).contains(&bucket) || vs.user_version() != 0 {
            return Err(Error::data_loss("bad C bucket or sequence", key));
        }
        Ok((
            bucket,
            CommitVersion::from_vs10(
                vs.transaction_version()
                    .try_into()
                    .expect("versionstamp is 10 bytes"),
            ),
        ))
    }

    pub fn pack_counter_key(&self, resource: &str) -> Vec<u8> {
        self.counter.pack(&(COUNTER_KIND, resource))
    }

    pub(crate) fn pack_m_key(&self, name: Meta) -> Vec<u8> {
        self.m.pack(&(name.name(),))
    }

    pub fn unpack_v_key(&self, key: &[u8]) -> Result<(Bytes, CommitVersion, i64), Error> {
        let (k, vs, chunk) = self
            .v
            .unpack::<(Vec<u8>, Versionstamp, i64)>(key)
            .map_err(|_| Error::data_loss("unparsable V key", &[]))?;
        let mut vs10 = [0u8; 10];
        vs10.copy_from_slice(vs.transaction_version());
        Ok((Bytes::from(k), CommitVersion::from_vs10(&vs10), chunk))
    }

    pub fn pack_lease_key(&self, commit: CommitVersion) -> Vec<u8> {
        self.lease
            .pack(&(1i64, Versionstamp::complete(*commit.as_vs10(), 0)))
    }

    pub fn pack_lease_versionstamped_key(&self) -> Vec<u8> {
        self.lease
            .pack_with_versionstamp(&(1i64, Versionstamp::incomplete(0)))
    }

    pub fn lease_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.lease.subspace(&(1i64,)).range()
    }

    pub fn unpack_lease_key(&self, key: &[u8]) -> Result<CommitVersion, Error> {
        let (vs,) = self
            .lease
            .subspace(&(1i64,))
            .unpack::<(Versionstamp,)>(key)
            .map_err(|_| Error::data_loss("bad lease key", key))?;
        Ok(CommitVersion::from_vs10(
            vs.transaction_version()
                .try_into()
                .expect("versionstamp contains 10 bytes"),
        ))
    }

    pub(crate) fn pack_grant_receipt_key(
        &self,
        member_id: u64,
        req_id: &[u8; REQ_ID_LEN],
    ) -> Vec<u8> {
        self.lease.pack(&(5i64, member_id, req_id.as_slice()))
    }

    pub(crate) fn stale_grant_receipt_range(&self, current_member_id: u64) -> (Vec<u8>, Vec<u8>) {
        (
            self.lease.subspace(&(5i64,)).range().0,
            self.lease.pack(&(5i64, current_member_id)),
        )
    }

    pub fn pack_expiry_key(&self, expire_at_ms: i64, commit: CommitVersion) -> Vec<u8> {
        self.lease.pack(&(
            2i64,
            expire_at_ms,
            Versionstamp::complete(*commit.as_vs10(), 0),
        ))
    }

    pub fn pack_expiry_versionstamped_key(&self, expire_at_ms: i64) -> Vec<u8> {
        self.lease
            .pack_with_versionstamp(&(2i64, expire_at_ms, Versionstamp::incomplete(0)))
    }

    pub fn expiry_range(&self, cutoff: i64) -> (Vec<u8>, Vec<u8>) {
        (
            self.lease.subspace(&(2i64,)).range().0,
            self.lease.subspace(&(2i64, cutoff)).range().1,
        )
    }

    pub fn unpack_expiry_key(&self, key: &[u8]) -> Result<(i64, CommitVersion), Error> {
        let (expire_at_ms, vs) = self
            .lease
            .subspace(&(2i64,))
            .unpack::<(i64, Versionstamp)>(key)
            .map_err(|_| Error::data_loss("bad expiry key", key))?;
        let commit = CommitVersion::from_vs10(
            vs.transaction_version()
                .try_into()
                .expect("versionstamp contains 10 bytes"),
        );
        Ok((expire_at_ms, commit))
    }

    pub fn pack_attachment_key(&self, commit: CommitVersion, key: &[u8]) -> Vec<u8> {
        self.lease
            .pack(&(3i64, Versionstamp::complete(*commit.as_vs10(), 0), key))
    }

    pub fn attachment_range(&self, commit: CommitVersion) -> (Vec<u8>, Vec<u8>) {
        self.lease
            .subspace(&(3i64, Versionstamp::complete(*commit.as_vs10(), 0)))
            .range()
    }

    pub fn unpack_attachment_key(&self, commit: CommitVersion, key: &[u8]) -> Result<Bytes, Error> {
        self.lease
            .subspace(&(3i64, Versionstamp::complete(*commit.as_vs10(), 0)))
            .unpack::<(Vec<u8>,)>(key)
            .map(|(key,)| Bytes::from(key))
            .map_err(|_| Error::data_loss("bad attachment key", key))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LRecord {
    pub tombstone: bool,
    pub create_self: bool,
    pub mod_commit: CommitVersion,
    pub create_rev: i64,
    pub version: i64,
    pub lease: i64,
    pub req_id: [u8; REQ_ID_LEN],
    pub raw_len: u32,
}

impl LRecord {
    pub fn encode(&self) -> [u8; L_RECORD_LEN] {
        let mut b = [0u8; L_RECORD_LEN];
        bincode::serde::encode_into_slice(self, &mut b, VALUE_CODEC)
            .expect("L record fits L_RECORD_LEN");
        b
    }

    pub fn encode_versionstamped(&self) -> Vec<u8> {
        let mut rec = self.clone();
        rec.mod_commit = CommitVersion::PLACEHOLDER;
        let mut b = rec.encode().to_vec();
        b.extend_from_slice(&L_VERSIONSTAMP_OFFSET.to_le_bytes());
        b
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map(|(rec, _)| rec)
            .map_err(|_| Error::data_loss("bad L record", &[]))
    }

    pub fn view(&self, mod_rev: i64) -> Option<KeyValueMeta> {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VHeader {
    pub chunks: u16,
    pub raw_len: u32,
    pub create_self: bool,
    pub create_rev: i64,
    pub version: i64,
    pub lease: i64,
    pub req_id: [u8; REQ_ID_LEN],
}

impl VHeader {
    pub fn encode(&self) -> [u8; V_HEADER_LEN] {
        let mut b = [0u8; V_HEADER_LEN];
        bincode::serde::encode_into_slice(self, &mut b, VALUE_CODEC)
            .expect("V header fits V_HEADER_LEN");
        b
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map(|(rec, _)| rec)
            .map_err(|_| Error::data_loss("bad V header", &[]))
    }

    pub fn tombstone() -> Self {
        Self {
            chunks: 0,
            raw_len: 0,
            create_self: false,
            create_rev: 0,
            version: 0,
            lease: 0,
            req_id: [0; REQ_ID_LEN],
        }
    }

    pub fn view(&self, commit: CommitVersion, mod_rev: i64) -> Option<KeyValueMeta> {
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
            lease: self.lease,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CRecord {
    pub op: u8,
    pub prev_tombstone: bool,
    pub prev_commit: CommitVersion,
    pub key: Bytes,
}

impl CRecord {
    pub fn encode(&self) -> Vec<u8> {
        bincode::serde::encode_to_vec(self, VALUE_CODEC).expect("C record encode")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let (record, used): (Self, usize) = bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map_err(|_| Error::data_loss("bad C record", &[]))?;
        if used != bytes.len() || !matches!(record.op, OP_PUT | OP_DELETE) || record.key.is_empty()
        {
            return Err(Error::data_loss("bad C record", &record.key));
        }
        Ok(record)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct KeyValueMeta {
    pub commit: CommitVersion,
    pub mod_rev: i64,
    pub create_rev: i64,
    pub version: i64,
    pub raw_len: u32,
    pub lease: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRecord {
    pub expire_at_ms: i64,
    pub expiring: bool,
}

impl LeaseRecord {
    pub fn encode(&self) -> [u8; 9] {
        let mut bytes = [0; 9];
        bincode::serde::encode_into_slice(self, &mut bytes, VALUE_CODEC)
            .expect("lease record fits 9 bytes");
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() != 9 {
            return Err(Error::data_loss("bad lease record length", &[]));
        }
        bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map(|(record, _)| record)
            .map_err(|_| Error::data_loss("bad lease record", &[]))
    }
}
