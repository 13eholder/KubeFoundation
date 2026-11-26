use bytes::Bytes;
use foundationdb::tuple::Versionstamp;
use serde::{Deserialize, Serialize};

use super::{Layout, VERSIONSTAMP_USER_VERSION, decode_fixed, encode_fixed, unpack_vs10};
use crate::Error;
use crate::rev::CommitVersion;

const LEASE_KEY_RECORD: i64 = 1;
const LEASE_KEY_EXPIRY: i64 = 2;
const LEASE_KEY_ATTACHMENT: i64 = 3;
pub(crate) const LEASE_REVOKING_EXPIRY_MS: i64 = 0;
pub(crate) const LEASE_RECORD_LEN: usize = 17;

impl Layout {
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

    #[cfg(all(test, feature = "fdb-tests"))]
    pub(crate) fn lease_record_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.lease.subspace(&(LEASE_KEY_RECORD,)).range()
    }

    pub(crate) fn pack_lease_expiry_key(&self, expiry_ms: i64, commit: CommitVersion) -> Vec<u8> {
        self.lease.pack(&(
            LEASE_KEY_EXPIRY,
            expiry_ms,
            Versionstamp::complete(*commit.as_vs10(), VERSIONSTAMP_USER_VERSION),
        ))
    }

    pub(crate) fn pack_lease_expiry_versionstamped_key(&self, expiry_ms: i64) -> Vec<u8> {
        self.lease.pack_with_versionstamp(&(
            LEASE_KEY_EXPIRY,
            expiry_ms,
            Versionstamp::incomplete(VERSIONSTAMP_USER_VERSION),
        ))
    }

    pub(crate) fn lease_expired_range(&self, now_ms: i64) -> (Vec<u8>, Vec<u8>) {
        let begin = self.lease.subspace(&(LEASE_KEY_EXPIRY,)).range().0;
        let end = self.lease.subspace(&(LEASE_KEY_EXPIRY, now_ms)).range().1;
        (begin, end)
    }

    pub(crate) fn lease_unexpired_range(&self, now_ms: i64) -> (Vec<u8>, Vec<u8>) {
        let begin = self.lease.subspace(&(LEASE_KEY_EXPIRY, now_ms)).range().1;
        let end = self.lease.subspace(&(LEASE_KEY_EXPIRY,)).range().1;
        (begin, end)
    }

    #[cfg(all(test, feature = "fdb-tests"))]
    pub(crate) fn lease_expiry_range(&self) -> (Vec<u8>, Vec<u8>) {
        self.lease.subspace(&(LEASE_KEY_EXPIRY,)).range()
    }

    pub(crate) fn unpack_lease_expiry_key(
        &self,
        key: &[u8],
    ) -> Result<(i64, CommitVersion), Error> {
        let (expiry_ms, versionstamp) = self
            .lease
            .subspace(&(LEASE_KEY_EXPIRY,))
            .unpack::<(i64, Versionstamp)>(key)
            .map_err(|_| Error::data_loss("bad lease expiry key", key))?;
        let (commit, user_version) = unpack_vs10(&versionstamp);
        if user_version != VERSIONSTAMP_USER_VERSION {
            return Err(Error::data_loss("bad lease expiry versionstamp", key));
        }
        Ok((expiry_ms, commit))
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LeaseRecord {
    pub(crate) ttl_secs: i64,
    pub(crate) expire_at_ms: i64,
    pub(crate) revoking: bool,
}

impl LeaseRecord {
    pub(crate) fn encode(&self) -> [u8; LEASE_RECORD_LEN] {
        encode_fixed(self)
    }

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        decode_fixed::<Self, LEASE_RECORD_LEN>(bytes, key, "bad lease record")
    }
}
