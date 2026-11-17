use bytes::{Buf, Bytes};
use foundationdb::tuple::{Subspace, Versionstamp};
use serde::{Deserialize, Serialize};

use crate::Error;
use crate::rev::CommitVersion;

const SUB_LATEST: i64 = 1;
const SUB_VALUE: i64 = 2;
const SUB_CHANGE: i64 = 3;
const SUB_COUNTER: i64 = 4;
const SUB_META: i64 = 5;
const SUB_LEASE: i64 = 6;
const SUB_REQ: i64 = 7;
const COUNTER_KIND: i64 = 4;

pub(crate) const LEASE_KEY_RECORD: i64 = 1;
const LEASE_KEY_EXPIRE: i64 = 2;
const LEASE_KEY_ATTACHMENT: i64 = 3;

const VERSIONSTAMP_USER_VERSION: u16 = 0;

pub(crate) const LATEST_RECORD_LEN: usize = 40;
pub(crate) const VALUE_HEADER_LEN: usize = 31;
pub(crate) const LEASE_RECORD_LEN: usize = 9;
pub(crate) const REQUEST_RECEIPT_LEN: usize = 10;

const LATEST_VERSIONSTAMP_OFFSET: u32 = 2;

pub(crate) const OP_PUT: u8 = 1;
pub(crate) const OP_DELETE: u8 = 2;

pub(crate) const REGISTRY_PREFIX: &[u8] = b"/registry/";
pub(crate) const SCHEMA_VERSION: u64 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub(crate) enum RequestKind {
    Grant = 1,
    Cas = 2,
}

pub(crate) const CHANGE_BUCKETS: u32 = 128;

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
    CompactRevision,
    MemberId,
}

impl Meta {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Schema => "schema",
            Self::Base => "base",
            Self::CompactRevision => "compact_revision",
            Self::MemberId => "member_id",
        }
    }
}

pub(crate) fn fnv1a32(data: &[u8]) -> u32 {
    let mut hash: u32 = 0x811C_9DC5;
    for &b in data {
        hash ^= u32::from(b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

pub(crate) fn change_bucket(key: &[u8]) -> i64 {
    (fnv1a32(key) % CHANGE_BUCKETS) as i64
}

pub(crate) fn resource_of(key: &[u8]) -> Option<&str> {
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
    change: Subspace,
    counter: Subspace,
    meta: Subspace,
    lease: Subspace,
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

    pub(crate) fn pack_change_versionstamped_key(&self, bucket: i64) -> Vec<u8> {
        self.change
            .pack_with_versionstamp(&(bucket, &Versionstamp::incomplete(VERSIONSTAMP_USER_VERSION)))
    }

    pub(crate) fn change_bucket_range(
        &self,
        bucket: i64,
        start: CommitVersion,
        end: CommitVersion,
    ) -> (Vec<u8>, Vec<u8>) {
        let begin = Versionstamp::complete(*start.as_vs10(), VERSIONSTAMP_USER_VERSION);
        let end = Versionstamp::complete(*end.as_vs10(), VERSIONSTAMP_USER_VERSION);
        (
            self.change.pack(&(bucket, begin)),
            self.change.subspace(&(bucket, end)).range().1,
        )
    }

    pub(crate) fn change_bucket_compact_range(
        &self,
        bucket: i64,
        end: CommitVersion,
    ) -> (Vec<u8>, Vec<u8>) {
        let end = Versionstamp::complete(*end.as_vs10(), VERSIONSTAMP_USER_VERSION);
        (
            self.change.subspace(&(bucket,)).range().0,
            self.change.pack(&(bucket, end)),
        )
    }

    pub(crate) fn unpack_change_key(&self, key: &[u8]) -> Result<(i64, CommitVersion), Error> {
        let (bucket, versionstamp) = self
            .change
            .unpack::<(i64, Versionstamp)>(key)
            .map_err(|_| Error::data_loss("bad change key", key))?;
        if !(0..CHANGE_BUCKETS as i64).contains(&bucket)
            || versionstamp.user_version() != VERSIONSTAMP_USER_VERSION
        {
            return Err(Error::data_loss("bad change bucket or sequence", key));
        }
        Ok((
            bucket,
            CommitVersion::from_vs10(
                versionstamp
                    .transaction_version()
                    .try_into()
                    .expect("versionstamp is 10 bytes"),
            ),
        ))
    }

    pub(crate) fn pack_counter_key(&self, resource: &str) -> Vec<u8> {
        self.counter.pack(&(COUNTER_KIND, resource))
    }

    pub(crate) fn pack_meta_key(&self, name: Meta) -> Vec<u8> {
        self.meta.pack(&(name.name(),))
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

    pub(crate) fn pack_lease_record_key(&self, commit: CommitVersion) -> Vec<u8> {
        self.lease.pack(&(
            LEASE_KEY_RECORD,
            Versionstamp::complete(*commit.as_vs10(), VERSIONSTAMP_USER_VERSION),
        ))
    }

    pub(crate) fn pack_lease_record_versionstamped_key(&self) -> Vec<u8> {
        self.lease.pack_with_versionstamp(&(
            LEASE_KEY_RECORD,
            Versionstamp::incomplete(VERSIONSTAMP_USER_VERSION),
        ))
    }

    pub(crate) fn pack_req_key(&self, kind: RequestKind, member_id: u64, seq: u64) -> Vec<u8> {
        self.request.pack(&(kind as i64, member_id, seq))
    }

    pub(crate) fn req_clear_range(
        &self,
        kind: RequestKind,
        member_id: u64,
        safe_seq: u64,
    ) -> (Vec<u8>, Vec<u8>) {
        (
            self.request.subspace(&(kind as i64,)).range().0,
            self.request.pack(&(kind as i64, member_id, safe_seq)),
        )
    }

    pub(crate) fn pack_lease_expire_key(
        &self,
        expire_at_ms: i64,
        commit: CommitVersion,
    ) -> Vec<u8> {
        self.lease.pack(&(
            LEASE_KEY_EXPIRE,
            expire_at_ms,
            Versionstamp::complete(*commit.as_vs10(), VERSIONSTAMP_USER_VERSION),
        ))
    }

    pub(crate) fn pack_lease_expire_versionstamped_key(&self, expire_at_ms: i64) -> Vec<u8> {
        self.lease.pack_with_versionstamp(&(
            LEASE_KEY_EXPIRE,
            expire_at_ms,
            Versionstamp::incomplete(VERSIONSTAMP_USER_VERSION),
        ))
    }

    pub(crate) fn lease_expire_range(&self, cutoff: i64) -> (Vec<u8>, Vec<u8>) {
        (
            self.lease.subspace(&(LEASE_KEY_EXPIRE,)).range().0,
            self.lease.subspace(&(LEASE_KEY_EXPIRE, cutoff)).range().1,
        )
    }

    pub(crate) fn unpack_lease_expire_key(
        &self,
        key: &[u8],
    ) -> Result<(i64, CommitVersion), Error> {
        let (expire_at_ms, versionstamp) = self
            .lease
            .subspace(&(LEASE_KEY_EXPIRE,))
            .unpack::<(i64, Versionstamp)>(key)
            .map_err(|_| Error::data_loss("bad lease expire key", key))?;
        let commit = CommitVersion::from_vs10(
            versionstamp
                .transaction_version()
                .try_into()
                .expect("versionstamp contains 10 bytes"),
        );
        Ok((expire_at_ms, commit))
    }

    pub(crate) fn pack_lease_attachment_key(&self, commit: CommitVersion, key: &[u8]) -> Vec<u8> {
        self.lease.pack(&(
            LEASE_KEY_ATTACHMENT,
            Versionstamp::complete(*commit.as_vs10(), VERSIONSTAMP_USER_VERSION),
            key,
        ))
    }

    pub(crate) fn lease_attachment_range(&self, commit: CommitVersion) -> (Vec<u8>, Vec<u8>) {
        self.lease
            .subspace(&(
                LEASE_KEY_ATTACHMENT,
                Versionstamp::complete(*commit.as_vs10(), VERSIONSTAMP_USER_VERSION),
            ))
            .range()
    }

    pub(crate) fn unpack_lease_attachment_key(
        &self,
        commit: CommitVersion,
        key: &[u8],
    ) -> Result<Bytes, Error> {
        self.lease
            .subspace(&(
                LEASE_KEY_ATTACHMENT,
                Versionstamp::complete(*commit.as_vs10(), VERSIONSTAMP_USER_VERSION),
            ))
            .unpack::<(Vec<u8>,)>(key)
            .map(|(key,)| Bytes::from(key))
            .map_err(|_| Error::data_loss("bad lease attachment key", key))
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
            lease: self.lease,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ChangeRecord {
    pub(crate) op: u8,
    pub(crate) prev_tombstone: bool,
    pub(crate) prev_commit: CommitVersion,
    pub(crate) key: Bytes,
}

impl ChangeRecord {
    pub(crate) fn encode(&self) -> Vec<u8> {
        bincode::serde::encode_to_vec(self, VALUE_CODEC).expect("change record encode")
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let (record, used): (Self, usize) =
            bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
                .map_err(|_| Error::data_loss("bad change record", &[]))?;
        if used != bytes.len() || !matches!(record.op, OP_PUT | OP_DELETE) || record.key.is_empty()
        {
            return Err(Error::data_loss("bad change record", &record.key));
        }
        Ok(record)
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LeaseRecord {
    pub(crate) expire_at_ms: i64,
    pub(crate) expiring: bool,
}

impl LeaseRecord {
    pub(crate) fn encode(&self) -> [u8; LEASE_RECORD_LEN] {
        let mut bytes = [0; LEASE_RECORD_LEN];
        bincode::serde::encode_into_slice(self, &mut bytes, VALUE_CODEC)
            .expect("lease record fits LEASE_RECORD_LEN");
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() != LEASE_RECORD_LEN {
            return Err(Error::data_loss("bad lease record length", &[]));
        }
        bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
            .map(|(record, _)| record)
            .map_err(|_| Error::data_loss("bad lease record", &[]))
    }
}
