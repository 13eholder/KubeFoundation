use bytes::Bytes;
use foundationdb::tuple::{Subspace, Versionstamp};
use serde::{Deserialize, Serialize};

use crate::error::Error;
use crate::fdb::Mutation;
use crate::rev::{CommitVersion, RevisionCodec};
use crate::value::{self, CHUNK_SIZE, ChunkAssembly, ValueLayout};

pub const SUB_L: i64 = 1;
pub const SUB_V: i64 = 2;
pub const SUB_C: i64 = 3;
pub const SUB_COUNTER: i64 = 4;
pub const SUB_M: i64 = 5;
pub const COUNTER_KIND: i64 = 4;

pub const L_RECORD_LEN: usize = 56;
pub const V_HEADER_LEN: usize = 47;
pub const C_HEADER_LEN: usize = 20;
pub const REQ_ID_LEN: usize = 16;

pub const L_MUTATION_PARAM_LEN: usize = 60;

const L_VERSIONSTAMP_OFFSET: u32 = 2;
const CODEC: bincode::config::Configuration<
    bincode::config::LittleEndian,
    bincode::config::Fixint,
    bincode::config::NoLimit,
> = bincode::config::standard().with_fixed_int_encoding();

pub const OP_PUT: u8 = 1;
pub const OP_DELETE: u8 = 2;

pub const REGISTRY_PREFIX: &[u8] = b"/registry/";
pub const SCHEMA_VERSION: i64 = 2;

pub const MAX_KEY_BYTES: usize = 10_000;
pub const C_BUCKETS: u32 = 128;
pub const COUNTER_SHARDS: u32 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Meta {
    Schema,
    Base,
    CompactRev,
    ClusterId,
    MemberSeq,
}

impl Meta {
    pub fn name(self) -> &'static str {
        match self {
            Self::Schema => "schema",
            Self::Base => "base",
            Self::CompactRev => "compact_rev",
            Self::ClusterId => "cluster_id",
            Self::MemberSeq => "member_seq",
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

pub fn counter_shard(key: &[u8]) -> i64 {
    ((fnv1a32(key) >> 16) % COUNTER_SHARDS) as i64
}

pub fn resource_of(key: &[u8]) -> Option<&str> {
    let rest = key.strip_prefix(REGISTRY_PREFIX)?;
    let idx = rest.iter().position(|&b| b == b'/')?;
    let (first, tail) = rest.split_at(idx);
    let tail = &tail[1..];
    if !first.is_ascii() || first.is_empty() {
        return None;
    }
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

pub fn ensure_key_size(packed: &[u8]) -> Result<(), Error> {
    if packed.len() > MAX_KEY_BYTES {
        return Err(Error::Invalid("key exceeds maximum encoded size"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrefixEnd {
    All,
    At(Bytes),
}

pub fn prefix_end(prefix: &[u8]) -> PrefixEnd {
    for i in (0..prefix.len()).rev() {
        if prefix[i] != 0xFF {
            let mut end = prefix[..=i].to_vec();
            end[i] += 1;
            return PrefixEnd::At(Bytes::from(end));
        }
    }
    PrefixEnd::All
}

pub fn continue_key(key: &[u8]) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    Bytes::from(next)
}

#[derive(Debug, Clone)]
pub struct Layout {
    l: Subspace,
    v: Subspace,
    c: Subspace,
    counter: Subspace,
    m: Subspace,
}

impl Layout {
    pub fn new(prefix: Vec<u8>) -> Self {
        let root = Subspace::from_bytes(prefix);
        Self {
            l: root.subspace(&(SUB_L,)),
            v: root.subspace(&(SUB_V,)),
            c: root.subspace(&(SUB_C,)),
            counter: root.subspace(&(SUB_COUNTER,)),
            m: root.subspace(&(SUB_M,)),
        }
    }

    pub fn unpack_l_key(&self, key: &[u8]) -> Result<Bytes, Error> {
        self.l
            .unpack::<(Vec<u8>,)>(key)
            .map(|(k,)| Bytes::from(k))
            .map_err(|_| Error::data_loss("unparsable L key", &[]))
    }

    pub fn l_key(&self, key: &[u8]) -> Vec<u8> {
        self.l.pack(&(key,))
    }

    pub fn decode_l(&self, key: &[u8], value: &[u8]) -> Result<(Bytes, LRecord), Error> {
        Ok((self.unpack_l_key(key)?, LRecord::decode(value)?))
    }

    pub fn l_range(&self, start: &[u8], end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
        let begin = self.l.pack(&(start,));
        let stop = match end {
            Some(e) => self.l.pack(&(e,)),
            None => self.l.range().1,
        };
        (begin, stop)
    }

    pub fn v_versionstamped_param(&self, key: &[u8], chunk: i64) -> Vec<u8> {
        self.v
            .pack_with_versionstamp(&(key, &Versionstamp::incomplete(0), chunk))
    }

    pub fn v_after_bound(&self, key: &[u8], attempt_read_version: i64) -> (Vec<u8>, Vec<u8>) {
        let mut vs10 = [0u8; 10];
        vs10[0..8].copy_from_slice(&attempt_read_version.to_be_bytes());
        vs10[8..10].copy_from_slice(&[0xFF; 2]);
        let vs = Versionstamp::complete(vs10, 0);
        (
            self.v.pack(&(key, vs, i64::MIN)),
            self.v.subspace(&(key,)).range().1,
        )
    }

    pub fn v_key(&self, key: &[u8], cv: CommitVersion, chunk: i64) -> Vec<u8> {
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

    pub fn c_versionstamped_param(&self, bucket: i64) -> Vec<u8> {
        self.c
            .pack_with_versionstamp(&(bucket, &Versionstamp::incomplete(0)))
    }

    pub fn c_all_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.c.range()
    }

    pub fn counter_key(&self, resource: &str, shard: i64) -> Vec<u8> {
        self.counter.pack(&(COUNTER_KIND, resource, shard))
    }

    pub fn counter_range(&self, resource: &str) -> (Vec<u8>, Vec<u8>) {
        self.counter.subspace(&(COUNTER_KIND, resource)).range()
    }

    pub fn m_key(&self, name: Meta) -> Vec<u8> {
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

    pub fn chunk0_payload(chunk0: &[u8]) -> Result<&[u8], Error> {
        VHeader::split_chunk0(chunk0).map(|(_, payload)| payload)
    }

    pub fn header_view(
        chunk0: &[u8],
        cv: CommitVersion,
        codec: RevisionCodec,
    ) -> Result<Option<Visible>, Error> {
        let (header, _) = VHeader::split_chunk0(chunk0)?;
        header.view(cv, codec)
    }

    pub fn push_value_chunk(
        &self,
        assembly: &mut ChunkAssembly,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Error> {
        let (_, _, chunk) = self.unpack_v_key(key)?;
        let payload = if chunk == 0 {
            VHeader::split_chunk0(value)?.1
        } else {
            value
        };
        assembly.push(payload);
        Ok(())
    }

    pub fn encode_meta(value: i64) -> [u8; 8] {
        value.to_le_bytes()
    }

    pub fn decode_meta(bytes: &[u8]) -> Result<i64, Error> {
        bytes
            .try_into()
            .map(i64::from_le_bytes)
            .map_err(|_| Error::data_loss("bad M value length", &[]))
    }

    pub fn decode_counter(bytes: &[u8]) -> Result<i64, Error> {
        bytes
            .try_into()
            .map(i64::from_le_bytes)
            .map_err(|_| Error::data_loss("bad counter value", &[]))
    }

    pub fn set_meta(&self, out: &mut Vec<Mutation>, name: Meta, value: i64) {
        out.push(Mutation::Set {
            key: self.m_key(name),
            value: Self::encode_meta(value).to_vec(),
        });
    }

    pub fn stage_put(
        &self,
        key: &Bytes,
        value: &Bytes,
        req_id: &[u8; REQ_ID_LEN],
        old: Option<&LRecord>,
        codec: RevisionCodec,
    ) -> Result<Vec<Mutation>, Error> {
        let was_live = old.is_some_and(|o| !o.tombstone);
        let plan = value::plan(value.len())?;
        let version = match old {
            Some(o) if !o.tombstone => o
                .version
                .checked_add(1)
                .ok_or_else(|| Error::data_loss("version overflow", key))?,
            _ => 1,
        };
        let create_rev = match old {
            Some(o) if !o.tombstone => {
                if o.create_self {
                    codec.from_commit(o.mod_commit)?
                } else {
                    o.create_rev
                }
            }
            _ => 0,
        };
        let create_self = !was_live;
        let header = VHeader {
            chunks: plan.chunks as u16,
            raw_len: value.len() as u32,
            create_self,
            create_rev,
            version,
            lease: 0,
            req_id: *req_id,
        };
        let mut mutations = self.stage_v_chunks(key, &plan, value, &header)?;
        let l_key = self.l_key(key);
        ensure_key_size(&l_key)?;
        let l = LRecord {
            tombstone: false,
            create_self,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev,
            version,
            lease: 0,
            req_id: *req_id,
            raw_len: value.len() as u32,
        };
        mutations.push(Mutation::SetVersionstampedValue {
            key: l_key,
            value: l.encode_versionstamped_param(),
        });
        let c = CRecord {
            op: OP_PUT,
            prev_tombstone: old.is_some_and(|o| o.tombstone),
            prev_commit: old.map(|o| o.mod_commit).unwrap_or(CommitVersion::ZERO),
            key: key.clone(),
        };
        let c_key = self.c_versionstamped_param(c_bucket(key));
        ensure_key_size(&c_key)?;
        mutations.push(Mutation::SetVersionstampedKey {
            key: c_key,
            value: c.encode(),
        });
        if !was_live {
            self.counter_add(&mut mutations, key, 1)?;
        }
        Ok(mutations)
    }

    pub fn stage_delete(
        &self,
        key: &Bytes,
        req_id: &[u8; REQ_ID_LEN],
        old: &LRecord,
    ) -> Result<Vec<Mutation>, Error> {
        let plan = value::plan(0)?;
        let mut header = VHeader::tombstone();
        header.req_id = *req_id;
        let mut mutations = self.stage_v_chunks(key, &plan, &Bytes::new(), &header)?;
        let l_key = self.l_key(key);
        ensure_key_size(&l_key)?;
        let l = LRecord {
            tombstone: true,
            create_self: false,
            mod_commit: CommitVersion::PLACEHOLDER,
            create_rev: 0,
            version: 0,
            lease: 0,
            req_id: *req_id,
            raw_len: 0,
        };
        mutations.push(Mutation::SetVersionstampedValue {
            key: l_key,
            value: l.encode_versionstamped_param(),
        });
        let c = CRecord {
            op: OP_DELETE,
            prev_tombstone: false,
            prev_commit: old.mod_commit,
            key: key.clone(),
        };
        let c_key = self.c_versionstamped_param(c_bucket(key));
        ensure_key_size(&c_key)?;
        mutations.push(Mutation::SetVersionstampedKey {
            key: c_key,
            value: c.encode(),
        });
        self.counter_add(&mut mutations, key, -1)?;
        Ok(mutations)
    }

    fn stage_v_chunks(
        &self,
        key: &Bytes,
        plan: &ValueLayout,
        value: &Bytes,
        header: &VHeader,
    ) -> Result<Vec<Mutation>, Error> {
        let mut mutations = Vec::with_capacity(plan.chunks);
        for chunk in 0..plan.chunks {
            let param = self.v_versionstamped_param(key, chunk as i64);
            ensure_key_size(&param)?;
            let start = chunk * CHUNK_SIZE;
            let payload_range = start..start + plan.payload_len(chunk);
            let mut data = Vec::with_capacity(V_HEADER_LEN + payload_range.len());
            if chunk == 0 {
                data.extend_from_slice(&header.encode());
            }
            data.extend_from_slice(&value[payload_range]);
            mutations.push(Mutation::SetVersionstampedKey {
                key: param,
                value: data,
            });
        }
        Ok(mutations)
    }

    fn counter_add(&self, out: &mut Vec<Mutation>, key: &[u8], delta: i64) -> Result<(), Error> {
        if let Some(resource) = resource_of(key) {
            let counter_key = self.counter_key(resource, counter_shard(key));
            ensure_key_size(&counter_key)?;
            out.push(Mutation::Add {
                key: counter_key,
                delta,
            });
        }
        Ok(())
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
        bincode::serde::encode_into_slice(self, &mut b, CODEC).expect("L record fits L_RECORD_LEN");
        b
    }

    pub fn encode_versionstamped_param(&self) -> Vec<u8> {
        let mut rec = self.clone();
        rec.mod_commit = CommitVersion::PLACEHOLDER;
        let mut b = rec.encode().to_vec();
        b.extend_from_slice(&L_VERSIONSTAMP_OFFSET.to_le_bytes());
        b
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        bincode::serde::decode_from_slice(bytes, CODEC)
            .map(|(rec, _)| rec)
            .map_err(|_| Error::data_loss("bad L record", &[]))
    }

    pub fn live_view(&self, codec: RevisionCodec) -> Result<Option<Visible>, Error> {
        if self.tombstone {
            return Ok(None);
        }
        let mod_rev = codec.from_commit(self.mod_commit)?;
        Ok(Some(Visible {
            commit: self.mod_commit,
            mod_rev,
            create_rev: if self.create_self {
                mod_rev
            } else {
                self.create_rev
            },
            version: self.version,
            plan: value::plan(self.raw_len as usize)?,
        }))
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
        bincode::serde::encode_into_slice(self, &mut b, CODEC).expect("V header fits V_HEADER_LEN");
        b
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        bincode::serde::decode_from_slice(bytes, CODEC)
            .map(|(rec, _)| rec)
            .map_err(|_| Error::data_loss("bad V header", &[]))
    }

    pub fn split_chunk0(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (header, used) = bincode::serde::decode_from_slice(bytes, CODEC)
            .map_err(|_| Error::data_loss("bad V header", &[]))?;
        Ok((header, &bytes[used..]))
    }

    pub fn tombstone() -> Self {
        Self {
            chunks: 1,
            raw_len: 0,
            create_self: false,
            create_rev: 0,
            version: 0,
            lease: 0,
            req_id: [0; REQ_ID_LEN],
        }
    }

    pub fn view(
        &self,
        commit: CommitVersion,
        codec: RevisionCodec,
    ) -> Result<Option<Visible>, Error> {
        if self.version == 0 {
            return Ok(None);
        }
        let mod_rev = codec.from_commit(commit)?;
        Ok(Some(Visible {
            commit,
            mod_rev,
            create_rev: if self.create_self {
                mod_rev
            } else {
                self.create_rev
            },
            version: self.version,
            plan: value::plan(self.raw_len as usize)?,
        }))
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
        bincode::serde::encode_to_vec(self, CODEC).expect("C record encode")
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Visible {
    pub commit: CommitVersion,
    pub mod_rev: i64,
    pub create_rev: i64,
    pub version: i64,
    pub plan: ValueLayout,
}
