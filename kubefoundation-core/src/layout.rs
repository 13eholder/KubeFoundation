use bytes::Bytes;
use foundationdb::tuple::{Subspace, Versionstamp};
use serde::{Deserialize, Serialize};

use crate::error::Error;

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

pub const M_SCHEMA: &str = "schema";
pub const M_BASE: &str = "base";
pub const M_COMPACT_REV: &str = "compact_rev";
pub const M_CLUSTER_ID: &str = "cluster_id";
pub const M_MEMBER_SEQ: &str = "member_seq";
pub const SCHEMA_VERSION: i64 = 2;

pub const MAX_KEY_BYTES: usize = 10_000;
pub const C_BUCKETS: u32 = 128;
pub const COUNTER_SHARDS: u32 = 64;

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
    root: Subspace,
}

impl Layout {
    pub fn new(prefix: Vec<u8>) -> Self {
        Self {
            root: Subspace::from_bytes(prefix),
        }
    }

    fn sub(&self, id: i64) -> Subspace {
        self.root.subspace(&(id,))
    }

    pub fn unpack_l_key(&self, key: &[u8]) -> Result<Bytes, Error> {
        match self.root.unpack::<(i64, Vec<u8>)>(key) {
            Ok((sub, k)) if sub == SUB_L => Ok(Bytes::from(k)),
            _ => Err(Error::data_loss("unparsable L key", &[])),
        }
    }

    pub fn l_key(&self, key: &[u8]) -> Vec<u8> {
        self.sub(SUB_L).pack(&(key,))
    }

    pub fn l_range(&self, start: &[u8], end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
        let sub = self.sub(SUB_L);
        let begin = sub.pack(&(start,));
        let stop = match end {
            Some(e) => sub.pack(&(e,)),
            None => self.sub(SUB_L + 1).pack(&()),
        };
        (begin, stop)
    }

    pub fn v_versionstamped_param(&self, key: &[u8], chunk: i64) -> Vec<u8> {
        self.sub(SUB_V)
            .pack_with_versionstamp(&(key, &Versionstamp::incomplete(0), chunk))
    }

    pub fn v_after_bound(&self, key: &[u8], cv: i64) -> (Vec<u8>, Vec<u8>) {
        let mut vs10 = [0u8; 10];
        vs10[0..8].copy_from_slice(&cv.to_be_bytes());
        vs10[8..10].copy_from_slice(&[0xFF; 2]);
        let vs = Versionstamp::complete(vs10, 0);
        (
            self.sub(SUB_V).pack(&(key, vs, i64::MIN)),
            self.sub(SUB_V).subspace(&(key,)).range().1,
        )
    }

    pub fn v_key(&self, key: &[u8], vs: Versionstamp, chunk: i64) -> Vec<u8> {
        self.sub(SUB_V).pack(&(key, vs, chunk))
    }

    pub fn v_range(&self, key: &[u8]) -> (Vec<u8>, Vec<u8>) {
        self.sub(SUB_V).subspace(&(key,)).range()
    }

    pub fn v_version_range(&self, key: &[u8], vs: Versionstamp) -> (Vec<u8>, Vec<u8>) {
        self.sub(SUB_V).subspace(&(key, vs)).range()
    }

    pub fn c_versionstamped_param(&self, bucket: i64) -> Vec<u8> {
        self.sub(SUB_C)
            .pack_with_versionstamp(&(bucket, &Versionstamp::incomplete(0)))
    }

    pub fn c_all_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.sub(SUB_C).range()
    }

    pub fn counter_key(&self, resource: &str, shard: i64) -> Vec<u8> {
        self.sub(SUB_COUNTER).pack(&(COUNTER_KIND, resource, shard))
    }

    pub fn counter_range(&self, resource: &str) -> (Vec<u8>, Vec<u8>) {
        self.sub(SUB_COUNTER)
            .subspace(&(COUNTER_KIND, resource))
            .range()
    }

    pub fn m_key(&self, name: &str) -> Vec<u8> {
        self.sub(SUB_M).pack(&(name,))
    }

    pub fn unpack_v_key(&self, key: &[u8]) -> Result<(Bytes, Versionstamp, i64), Error> {
        match self.root.unpack::<(i64, Vec<u8>, Versionstamp, i64)>(key) {
            Ok((sub, k, vs, chunk)) if sub == SUB_V => {
                if vs.user_version() != 0 {
                    return Err(Error::data_loss("versionstamp user_version nonzero", &k));
                }
                Ok((Bytes::from(k), vs, chunk))
            }
            _ => Err(Error::data_loss("unparsable V key", &[])),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LRecord {
    pub tombstone: bool,
    pub create_self: bool,
    pub mod_commit: [u8; 10],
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
        rec.mod_commit = [0xFF; 10];
        let mut b = rec.encode().to_vec();
        b.extend_from_slice(&L_VERSIONSTAMP_OFFSET.to_le_bytes());
        b
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() != L_RECORD_LEN {
            return Err(Error::data_loss("bad L record length", &[]));
        }
        let (rec, used): (Self, usize) = bincode::serde::decode_from_slice(bytes, CODEC)
            .map_err(|_| Error::data_loss("bad L record", &[]))?;
        if used != L_RECORD_LEN {
            return Err(Error::data_loss("bad L record length", &[]));
        }
        if rec.mod_commit == [0xFF; 10] {
            return Err(Error::data_loss("L record not versionstamped", &[]));
        }
        if rec.lease != 0
            || rec.create_rev < 0
            || rec.version < 0
            || rec.raw_len as usize > crate::value::MAX_VALUE_BYTES
        {
            return Err(Error::data_loss("bad L record fields", &[]));
        }
        if rec.create_self && rec.create_rev != 0 {
            return Err(Error::data_loss("create_self with nonzero create_rev", &[]));
        }
        if !rec.create_self && !rec.tombstone && rec.create_rev == 0 {
            return Err(Error::data_loss("live L without create revision", &[]));
        }
        if rec.tombstone
            && (rec.create_rev != 0 || rec.version != 0 || rec.raw_len != 0 || rec.create_self)
        {
            return Err(Error::data_loss("tombstone L with payload fields", &[]));
        }
        if !rec.tombstone && rec.version == 0 {
            return Err(Error::data_loss("live L with zero version", &[]));
        }
        Ok(rec)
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
        if bytes.len() < V_HEADER_LEN {
            return Err(Error::data_loss("short V header", &[]));
        }
        let (rec, used): (Self, usize) = bincode::serde::decode_from_slice(bytes, CODEC)
            .map_err(|_| Error::data_loss("bad V header", &[]))?;
        if used != V_HEADER_LEN {
            return Err(Error::data_loss("bad V header", &[]));
        }
        if rec.lease != 0 || rec.create_rev < 0 {
            return Err(Error::data_loss("bad V header fields", &[]));
        }
        if rec.create_self && rec.create_rev != 0 {
            return Err(Error::data_loss("create_self with nonzero create_rev", &[]));
        }
        if rec.raw_len as usize > crate::value::MAX_VALUE_BYTES {
            return Err(Error::data_loss("V header raw_len exceeds limit", &[]));
        }
        let expected = crate::value::plan(rec.raw_len as usize)?;
        if rec.chunks as usize != expected.chunks {
            return Err(Error::data_loss("V chunk count mismatch", &[]));
        }
        if rec.version == 0 {
            if rec.chunks != 1 || rec.raw_len != 0 || rec.create_rev != 0 || rec.create_self {
                return Err(Error::data_loss("bad tombstone V header", &[]));
            }
        } else if !rec.create_self && rec.create_rev == 0 {
            return Err(Error::data_loss("live V without create revision", &[]));
        }
        Ok(rec)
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CRecord {
    pub op: u8,
    pub prev_tombstone: bool,
    pub prev_commit: [u8; 10],
    pub key: Bytes,
}

impl CRecord {
    pub fn encode(&self) -> Vec<u8> {
        bincode::serde::encode_to_vec(self, CODEC).expect("C record encode")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let (rec, used): (Self, usize) = bincode::serde::decode_from_slice(bytes, CODEC)
            .map_err(|_| Error::data_loss("bad C record", &[]))?;
        if used != bytes.len() {
            return Err(Error::data_loss("bad C record", &[]));
        }
        if rec.op != OP_PUT && rec.op != OP_DELETE {
            return Err(Error::data_loss("bad C op", &[]));
        }
        Ok(rec)
    }
}
