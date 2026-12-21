// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Lossless bidirectional mapping between FDB 10-byte [`CommitVersion`] and etcd 64-bit revisions.

use serde::{Deserialize, Serialize};

const COMMIT_VERSION_LEN: usize = 10;

/// Composite 10-byte big-endian FoundationDB commit versionstamp.
///
/// Bytes `0..8` store the FDB commit version and bytes `8..10` store the intra-commit batch order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct CommitVersion([u8; COMMIT_VERSION_LEN]);

impl CommitVersion {
    pub(crate) const PLACEHOLDER: Self = Self([0xFF; COMMIT_VERSION_LEN]);
    pub(crate) const ZERO: Self = Self([0; COMMIT_VERSION_LEN]);

    pub(crate) fn from_vs10(vs: &[u8; COMMIT_VERSION_LEN]) -> Self {
        Self(*vs)
    }

    pub(crate) fn as_vs10(&self) -> &[u8; COMMIT_VERSION_LEN] {
        &self.0
    }

    pub(crate) fn commit_version(&self) -> i64 {
        i64::from_be_bytes(self.0[..8].try_into().expect("commit version is 8 bytes"))
    }

    pub(crate) fn batch(&self) -> u16 {
        u16::from_be_bytes(self.0[8..].try_into().expect("batch is 2 bytes"))
    }
}

/// Converts between [`CommitVersion`] and etcd 64-bit revisions anchored at cluster `base`.
///
/// Formula: `revision = (commit_version - base) << 16 | batch`, where `base` is the read version
/// persisted at initial cluster bootstrap.
///
/// # Panics
/// Encoding panics if a version precedes `base` or exhausts the 47-bit delta space
/// (`0..(1 << 47) - 1`, reserving `+1` for exclusive end cursors); decoding panics on negative
/// revisions.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RevisionCodec {
    base: i64,
}

impl RevisionCodec {
    pub(crate) fn new(base: i64) -> Self {
        Self { base }
    }

    fn shift(&self, commit_version: i64, low: u16) -> i64 {
        let delta = commit_version
            .checked_sub(self.base)
            .expect("commit version precedes cluster base");
        assert!(
            (0..((1i64 << 47) - 1)).contains(&delta),
            "revision codec version space exhausted"
        );
        (delta << 16) | i64::from(low)
    }

    pub(crate) fn to_revision(self, commit: CommitVersion) -> i64 {
        self.shift(commit.commit_version(), commit.batch())
    }

    pub(crate) fn to_commit(self, revision: i64) -> CommitVersion {
        assert!(revision >= 0, "revision must be non-negative");
        let commit_version = self.base + (revision >> 16);
        let mut vs = [0u8; COMMIT_VERSION_LEN];
        vs[..8].copy_from_slice(&commit_version.to_be_bytes());
        vs[8..].copy_from_slice(&(revision as u16).to_be_bytes());
        CommitVersion::from_vs10(&vs)
    }

    /// Returns the upper-bound revision covering all batches at `read_version` (`low = 0xFFFF`).
    pub(crate) fn max_revision(&self, read_version: i64) -> i64 {
        self.shift(read_version, 0xFFFF)
    }
}
