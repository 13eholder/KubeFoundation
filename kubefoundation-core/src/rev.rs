use serde::{Deserialize, Serialize};

pub const COMMIT_VERSION_LEN: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CommitVersion([u8; COMMIT_VERSION_LEN]);

impl CommitVersion {
    pub const ZERO: Self = Self([0; COMMIT_VERSION_LEN]);
    pub const PLACEHOLDER: Self = Self([0xFF; COMMIT_VERSION_LEN]);

    pub fn from_vs10(vs: &[u8; COMMIT_VERSION_LEN]) -> Self {
        Self(*vs)
    }

    pub fn as_vs10(&self) -> &[u8; COMMIT_VERSION_LEN] {
        &self.0
    }

    pub fn cv(&self) -> i64 {
        i64::from_be_bytes(self.0[..8].try_into().expect("commit version is 8 bytes"))
    }

    pub fn batch(&self) -> u16 {
        u16::from_be_bytes(self.0[8..].try_into().expect("batch is 2 bytes"))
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

    fn shift(&self, cv: i64, low: u16) -> i64 {
        (cv - self.base) << 16 | low as i64
    }

    pub fn from_commit(&self, cv: CommitVersion) -> i64 {
        self.shift(cv.cv(), cv.batch())
    }

    pub fn versionstamp(&self, revision: i64) -> CommitVersion {
        let cv = self.base + (revision >> 16);
        let mut vs = [0u8; COMMIT_VERSION_LEN];
        vs[..8].copy_from_slice(&cv.to_be_bytes());
        vs[8..].copy_from_slice(&(revision as u16).to_be_bytes());
        CommitVersion::from_vs10(&vs)
    }

    pub fn read_upper(&self, rv: i64) -> i64 {
        if rv == self.base {
            return 0xFFFF;
        }
        self.shift(rv, 0xFFFF)
    }
}
