use bytes::Bytes;
use foundationdb::tuple::Versionstamp;
use serde::{Deserialize, Serialize};

use super::{Layout, VALUE_CODEC, VERSIONSTAMP_USER_VERSION};
use crate::Error;
use crate::rev::CommitVersion;
use crate::util::fnv1a32;

pub(crate) const OP_PUT: u8 = 1;
pub(crate) const OP_DELETE: u8 = 2;
pub(crate) const CHANGE_BUCKETS: u32 = 128;

pub(crate) fn change_bucket(key: &[u8]) -> i64 {
    (fnv1a32(key) % CHANGE_BUCKETS) as i64
}

impl Layout {
    pub(crate) fn pack_change_versionstamped_key(&self, bucket: i64, user_version: u16) -> Vec<u8> {
        self.change
            .pack_with_versionstamp(&(bucket, &Versionstamp::incomplete(user_version)))
    }

    pub(crate) fn change_bucket_commit_end(&self, bucket: i64, commit: CommitVersion) -> Vec<u8> {
        let end = Versionstamp::complete(*commit.as_vs10(), u16::MAX);
        self.change.subspace(&(bucket, end)).range().1
    }

    pub(crate) fn change_bucket_range(
        &self,
        bucket: i64,
        start: CommitVersion,
        end: CommitVersion,
    ) -> (Vec<u8>, Vec<u8>) {
        let begin = Versionstamp::complete(*start.as_vs10(), VERSIONSTAMP_USER_VERSION);
        (
            self.change.pack(&(bucket, begin)),
            self.change_bucket_commit_end(bucket, end),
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

    pub(crate) fn unpack_change_key(&self, key: &[u8]) -> Result<(i64, CommitVersion, u16), Error> {
        let (bucket, versionstamp) = self
            .change
            .unpack::<(i64, Versionstamp)>(key)
            .map_err(|_| Error::data_loss("bad change key", key))?;
        if !(0..CHANGE_BUCKETS as i64).contains(&bucket) {
            return Err(Error::data_loss("bad change bucket", key));
        }
        Ok((
            bucket,
            CommitVersion::from_vs10(
                versionstamp
                    .transaction_version()
                    .try_into()
                    .expect("versionstamp is 10 bytes"),
            ),
            versionstamp.user_version(),
        ))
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

    pub(crate) fn decode(bytes: &[u8], key: &[u8]) -> Result<Self, Error> {
        let (record, used): (Self, usize) =
            bincode::serde::decode_from_slice(bytes, VALUE_CODEC)
                .map_err(|_| Error::data_loss("bad change record", key))?;
        if used != bytes.len() || !matches!(record.op, OP_PUT | OP_DELETE) || record.key.is_empty()
        {
            return Err(Error::data_loss("bad change record", key));
        }
        Ok(record)
    }
}
