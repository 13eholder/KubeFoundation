// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! TOML configuration loading and strict startup validation.
//!
//! Files are parsed with `deny_unknown_fields`; only `cluster_id`, `[listen]`, and
//! `[fdb].cluster_file` are required, while all remaining sections carry validated defaults.

use std::net::SocketAddr;

use serde::Deserialize;

use crate::Error;

const DEFAULT_FDB_CLIENT_THREADS: usize = 4;
const MAX_FDB_CLIENT_THREADS: usize = 1024;

const DEFAULT_LEASE_MS: u64 = 15_000;
const DEFAULT_RENEW_INTERVAL_MS: u64 = 3000;
const DEFAULT_SELF_FENCE_MS: u64 = 12_000;

const DEFAULT_SCAN_BATCH: usize = 1000;
const DEFAULT_SCAN_CONCURRENCY: usize = 128;
const DEFAULT_COMMIT_CACHE_ENTRIES: usize = 500_000;
const DEFAULT_VALUE_CACHE_BYTES: usize = 1024 * 1024 * 1024;
const DEFAULT_COMPACTOR_INTERVAL_MS: u64 = 300_000;
const DEFAULT_COMPACTOR_CONCURRENCY: usize = 4;
const DEFAULT_COMPACTOR_MAX_BATCHES_PER_SEC: u32 = 100;

pub(crate) const WATCH_PAGE_BYTES: usize = 1024 * 1024;
const DEFAULT_WATCH_PROGRESS_INTERVAL_MS: u64 = 10_000;
const DEFAULT_WATCH_EVENT_QUEUE: usize = 32;
const DEFAULT_WATCH_PUBLISH_BUFFER_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_WATCH_RECENT_BYTES: usize = 512 * 1024 * 1024;

const DEFAULT_MAX_REQUEST_BYTES: usize = 1_572_864;
const MIN_MAX_REQUEST_BYTES: usize = 64 * 1024;
pub(crate) const MAX_MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    cluster_id: u64,
    listen: ListenFile,
    fdb: FdbConfig,
    #[serde(default)]
    election: ElectionConfig,
    #[serde(default)]
    mvcc: MvccConfig,
    #[serde(default)]
    compactor: CompactorConfig,
    #[serde(default)]
    watch: WatchConfig,
    #[serde(default)]
    server: ServerConfig,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListenFile {
    client: SocketAddr,
    admin: Option<SocketAddr>,
}

/// FoundationDB cluster connection and client-thread settings.
///
/// `cluster_file` must be non-empty, `client_threads` must be in `1..=1024`, and any
/// provided optional path must not be blank.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FdbConfig {
    pub cluster_file: String,
    pub client_threads: usize,
    pub external_client_library: Option<String>,
    pub client_tmp_dir: Option<String>,
}

impl Default for FdbConfig {
    fn default() -> Self {
        Self {
            cluster_file: String::new(),
            client_threads: DEFAULT_FDB_CLIENT_THREADS,
            external_client_library: None,
            client_tmp_dir: None,
        }
    }
}

/// Active-standby leader election timing parameters.
///
/// # Invariants
/// - `renew_interval_ms > 0`
/// - `renew_interval_ms < self_fence_ms < lease_ms`
/// - `lease_ms >= 3 * renew_interval_ms`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ElectionConfig {
    pub lease_ms: u64,
    pub renew_interval_ms: u64,
    pub self_fence_ms: u64,
}

impl Default for ElectionConfig {
    fn default() -> Self {
        Self {
            lease_ms: DEFAULT_LEASE_MS,
            renew_interval_ms: DEFAULT_RENEW_INTERVAL_MS,
            self_fence_ms: DEFAULT_SELF_FENCE_MS,
        }
    }
}

/// MVCC range-scan concurrency and in-process cache budgets; all fields must be positive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MvccConfig {
    pub scan_batch: usize,
    pub scan_concurrency: usize,
    pub commit_cache_entries: usize,
    pub value_cache_bytes: usize,
}

impl Default for MvccConfig {
    fn default() -> Self {
        Self {
            scan_batch: DEFAULT_SCAN_BATCH,
            scan_concurrency: DEFAULT_SCAN_CONCURRENCY,
            commit_cache_entries: DEFAULT_COMMIT_CACHE_ENTRIES,
            value_cache_bytes: DEFAULT_VALUE_CACHE_BYTES,
        }
    }
}

/// Background physical compaction cadence, worker concurrency, and pacing; all fields must be positive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompactorConfig {
    pub interval_ms: u64,
    pub concurrency: usize,
    pub max_batches_per_sec: u32,
}

impl Default for CompactorConfig {
    fn default() -> Self {
        Self {
            interval_ms: DEFAULT_COMPACTOR_INTERVAL_MS,
            concurrency: DEFAULT_COMPACTOR_CONCURRENCY,
            max_batches_per_sec: DEFAULT_COMPACTOR_MAX_BATCHES_PER_SEC,
        }
    }
}

/// Watch progress cadence, per-stream queueing, and publish/history buffer budgets.
///
/// `progress_interval_ms` and `event_queue` must be positive, and `publish_buffer_bytes`
/// must be at least 1 MiB. Setting `recent_bytes` to `0` disables the in-memory ring so
/// lagging watchers replay directly from storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WatchConfig {
    pub progress_interval_ms: u64,
    pub event_queue: usize,
    pub publish_buffer_bytes: usize,
    pub recent_bytes: usize,
}

impl Default for WatchConfig {
    fn default() -> Self {
        Self {
            progress_interval_ms: DEFAULT_WATCH_PROGRESS_INTERVAL_MS,
            event_queue: DEFAULT_WATCH_EVENT_QUEUE,
            publish_buffer_bytes: DEFAULT_WATCH_PUBLISH_BUFFER_BYTES,
            recent_bytes: DEFAULT_WATCH_RECENT_BYTES,
        }
    }
}

/// gRPC server request-size limits; `max_request_bytes` must lie in `64 KiB..=4 MiB`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    pub max_request_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
        }
    }
}

/// Validated runtime configuration for a KubeFoundation instance.
#[derive(Debug, Clone)]
pub struct Config {
    pub cluster_id: u64,
    pub listen_client: SocketAddr,
    pub listen_admin: Option<SocketAddr>,
    pub fdb: FdbConfig,
    pub election: ElectionConfig,
    pub mvcc: MvccConfig,
    pub compactor: CompactorConfig,
    pub watch: WatchConfig,
    pub server: ServerConfig,
}

impl Config {
    /// Parses a TOML configuration document and validates all cross-field invariants.
    ///
    /// # Errors
    /// Returns [`Error::Config`] on TOML syntax or unknown-field errors, and
    /// [`Error::Invalid`] when any field or timing invariant is violated.
    pub fn load(text: &str) -> Result<Self, Error> {
        let file: ConfigFile = toml::from_str(text).map_err(|e| Error::Config(e.to_string()))?;
        let cfg = Self {
            cluster_id: file.cluster_id,
            listen_client: file.listen.client,
            listen_admin: file.listen.admin,
            fdb: file.fdb,
            election: file.election,
            mvcc: file.mvcc,
            compactor: file.compactor,
            watch: file.watch,
            server: file.server,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.listen_admin == Some(self.listen_client) {
            return Err(Error::Invalid(
                "listen.admin must differ from listen.client",
            ));
        }
        if self.fdb.cluster_file.trim().is_empty() {
            return Err(Error::Invalid("fdb.cluster_file must not be empty"));
        }
        if self.fdb.client_threads > MAX_FDB_CLIENT_THREADS {
            return Err(Error::Invalid("fdb.client_threads must be at most 1024"));
        }
        if self
            .fdb
            .external_client_library
            .as_deref()
            .is_some_and(|p| p.trim().is_empty())
        {
            return Err(Error::Invalid(
                "fdb.external_client_library must not be empty",
            ));
        }
        if self
            .fdb
            .client_tmp_dir
            .as_deref()
            .is_some_and(|p| p.trim().is_empty())
        {
            return Err(Error::Invalid("fdb.client_tmp_dir must not be empty"));
        }
        let positive_checks = [
            (self.cluster_id, "cluster_id must not be zero"),
            (
                self.fdb.client_threads as u64,
                "fdb.client_threads must be positive",
            ),
            (
                self.election.renew_interval_ms,
                "election.renew_interval_ms must be positive",
            ),
            (
                self.mvcc.scan_batch as u64,
                "mvcc.scan_batch must be positive",
            ),
            (
                self.mvcc.scan_concurrency as u64,
                "mvcc.scan_concurrency must be positive",
            ),
            (
                self.mvcc.commit_cache_entries as u64,
                "mvcc.commit_cache_entries must be positive",
            ),
            (
                self.mvcc.value_cache_bytes as u64,
                "mvcc.value_cache_bytes must be positive",
            ),
            (
                self.compactor.interval_ms,
                "compactor.interval_ms must be positive",
            ),
            (
                self.compactor.concurrency as u64,
                "compactor.concurrency must be positive",
            ),
            (
                u64::from(self.compactor.max_batches_per_sec),
                "compactor.max_batches_per_sec must be positive",
            ),
            (
                self.watch.progress_interval_ms,
                "watch.progress_interval_ms must be positive",
            ),
            (
                self.watch.event_queue as u64,
                "watch.event_queue must be positive",
            ),
        ];
        for (value, message) in positive_checks {
            if value == 0 {
                return Err(Error::Invalid(message));
            }
        }
        if self.election.self_fence_ms <= self.election.renew_interval_ms {
            return Err(Error::Invalid(
                "election.self_fence_ms must exceed renew_interval_ms",
            ));
        }
        if self.election.self_fence_ms >= self.election.lease_ms {
            return Err(Error::Invalid(
                "election.self_fence_ms must be less than lease_ms",
            ));
        }
        if self.election.lease_ms < self.election.renew_interval_ms.saturating_mul(3) {
            return Err(Error::Invalid(
                "election.lease_ms must be at least 3x renew_interval_ms",
            ));
        }
        if self.watch.publish_buffer_bytes < WATCH_PAGE_BYTES {
            return Err(Error::Invalid(
                "watch.publish_buffer_bytes must be at least 1 MiB",
            ));
        }
        if !(MIN_MAX_REQUEST_BYTES..=MAX_MAX_REQUEST_BYTES).contains(&self.server.max_request_bytes)
        {
            return Err(Error::Invalid(
                "server.max_request_bytes must be between 64 KiB and 4 MiB",
            ));
        }
        Ok(())
    }
}
