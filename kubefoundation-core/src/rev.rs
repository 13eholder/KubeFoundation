use crate::error::Error;

pub const COMMIT_VERSION_LEN: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitVersion {
    pub cv: i64,
    pub batch: u16,
}

impl CommitVersion {
    pub fn from_vs10(vs: &[u8; COMMIT_VERSION_LEN]) -> Self {
        let mut cv = [0u8; 8];
        cv.copy_from_slice(&vs[0..8]);
        let batch = u16::from_be_bytes([vs[8], vs[9]]);
        Self {
            cv: i64::from_be_bytes(cv),
            batch,
        }
    }

    pub fn from_versionstamp(vs: &foundationdb::tuple::Versionstamp) -> Result<Self, Error> {
        if vs.user_version() != 0 {
            return Err(Error::data_loss("versionstamp user_version nonzero", &[]));
        }
        let mut vs10 = [0u8; COMMIT_VERSION_LEN];
        vs10.copy_from_slice(vs.transaction_version());
        Ok(Self::from_vs10(&vs10))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RevisionCodec {
    base: i64,
}

impl RevisionCodec {
    pub fn new(base: i64) -> Self {
        Self { base }
    }

    pub fn base(&self) -> i64 {
        self.base
    }

    fn shift(&self, cv: i64, low: u16) -> Result<i64, Error> {
        if cv <= self.base {
            return Err(Error::data_loss("commit version not after base", &[]));
        }
        let rev = ((cv - self.base) as u128) << 16 | low as u128;
        i64::try_from(rev).map_err(|_| Error::data_loss("revision space exhausted", &[]))
    }

    pub fn from_commit(&self, vs: &[u8; COMMIT_VERSION_LEN]) -> Result<i64, Error> {
        let v = CommitVersion::from_vs10(vs);
        self.shift(v.cv, v.batch)
    }

    pub fn versionstamp(&self, revision: i64) -> Result<foundationdb::tuple::Versionstamp, Error> {
        if revision < 0 {
            return Err(Error::Invalid("revision must not be negative"));
        }
        let cv = self
            .base
            .checked_add(revision >> 16)
            .ok_or_else(|| Error::data_loss("commit version overflow", &[]))?;
        let mut vs = [0u8; COMMIT_VERSION_LEN];
        vs[..8].copy_from_slice(&cv.to_be_bytes());
        vs[8..].copy_from_slice(&(revision as u16).to_be_bytes());
        Ok(foundationdb::tuple::Versionstamp::complete(vs, 0))
    }

    pub fn read_upper(&self, rv: i64) -> Result<i64, Error> {
        if rv < self.base {
            return Err(Error::data_loss("read version below base", &[]));
        }
        if rv == self.base {
            return Ok(0xFFFF);
        }
        self.shift(rv, 0xFFFF)
    }
}
