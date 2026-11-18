use bytes::Bytes;
use foundationdb::tuple::Versionstamp;
use serde::{Deserialize, Serialize};

use super::{Layout, VALUE_CODEC, VERSIONSTAMP_USER_VERSION};
use crate::Error;
use crate::rev::CommitVersion;

pub(crate) const LEASE_KEY_RECORD: i64 = 1;
const LEASE_KEY_EXPIRE: i64 = 2;
const LEASE_KEY_ATTACHMENT: i64 = 3;
const LEASE_RECORD_LEN: usize = 9;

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
        if versionstamp.user_version() != VERSIONSTAMP_USER_VERSION {
            return Err(Error::data_loss("bad lease expire versionstamp", key));
        }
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
