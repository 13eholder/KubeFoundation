use std::net::SocketAddr;

use serde::Deserialize;

use crate::Error;

const DEFAULT_FDB_MAX_ATTEMPTS: usize = 6;
const DEFAULT_FDB_CLIENT_THREADS: usize = 4;
const MAX_FDB_CLIENT_THREADS: usize = 1024;

const DEFAULT_LEASE_MS: u64 = 15_000;
const DEFAULT_RENEW_INTERVAL_MS: u64 = 3000;
const DEFAULT_SELF_FENCE_MS: u64 = 12_000;
const DEFAULT_STEP_DOWN_TIMEOUT_MS: u64 = 1000;

const DEFAULT_SCAN_BATCH: usize = 1000;
const DEFAULT_SCAN_CONCURRENCY: usize = 128;
const DEFAULT_SCAN_WINDOW_MS: u64 = 2000;
const DEFAULT_COMPACT_BATCH: usize = 256;
const DEFAULT_COMMIT_CACHE_ENTRIES: usize = 500_000;
const DEFAULT_VALUE_CACHE_BYTES: usize = 1024 * 1024 * 1024;
const DEFAULT_COMPACTOR_INTERVAL_MS: u64 = 300_000;
const DEFAULT_COMPACTOR_CONCURRENCY: usize = 2;
const DEFAULT_COMPACTOR_MAX_BATCHES_PER_SEC: u32 = 20;
const DEFAULT_REVOKE_BATCH: usize = 1000;
const DEFAULT_REVOKE_PAGE_BYTES: usize = 1024 * 1024;
const DEFAULT_SCAN_INTERVAL_MS: u64 = 60_000;

const DEFAULT_WATCH_BROADCAST_CAPACITY: usize = 64;
const DEFAULT_WATCH_PAGE_BYTES: usize = 1024 * 1024;
const DEFAULT_WATCH_BUCKET_PAGE: usize = 16;
const DEFAULT_WATCH_SYNC_BUCKET_PAGE: usize = 128;
const DEFAULT_WATCH_METRICS_INTERVAL_MS: u64 = 1000;
const DEFAULT_WATCH_PROGRESS_INTERVAL_MS: u64 = 10_000;
const DEFAULT_WATCH_EVENT_QUEUE: usize = 64;
const DEFAULT_WATCH_PUBLISH_BUFFER_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_WATCH_RECENT_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_WATCH_RECENT_MAX_PAGES: usize = 8192;
const DEFAULT_WATCH_PUBLISH_BATCH_MS: u64 = 0;
const DEFAULT_WATCH_PUBLISH_STALL_MS: u64 = 1000;

const DEFAULT_LOSS_DRAIN_TIMEOUT_MS: u64 = 250;
const DEFAULT_GRACEFUL_DRAIN_TIMEOUT_MS: u64 = 5000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    cluster_id: u64,
    listen: ListenFile,
    fdb: FdbFile,
    #[serde(default)]
    election: ElectionConfig,
    #[serde(default)]
    mvcc: MvccConfig,
    #[serde(default)]
    compactor: CompactorConfig,
    #[serde(default)]
    lease: LeaseConfig,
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

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FdbFile {
    cluster_file: String,
    #[serde(default = "default_fdb_max_attempts")]
    max_attempts: usize,
    #[serde(default = "default_fdb_client_threads")]
    client_threads: usize,
    #[serde(default)]
    external_client_library: Option<String>,
    #[serde(default)]
    client_tmp_dir: Option<String>,
}

fn default_fdb_max_attempts() -> usize {
    DEFAULT_FDB_MAX_ATTEMPTS
}

fn default_fdb_client_threads() -> usize {
    DEFAULT_FDB_CLIENT_THREADS
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FdbConfig {
    pub cluster_file: String,
    pub max_attempts: usize,
    pub client_threads: usize,
    pub external_client_library: Option<String>,
    pub client_tmp_dir: Option<String>,
}

impl Default for FdbConfig {
    fn default() -> Self {
        Self {
            cluster_file: String::new(),
            max_attempts: DEFAULT_FDB_MAX_ATTEMPTS,
            client_threads: DEFAULT_FDB_CLIENT_THREADS,
            external_client_library: None,
            client_tmp_dir: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ElectionConfig {
    pub lease_ms: u64,
    pub renew_interval_ms: u64,
    pub self_fence_ms: u64,
    pub step_down_timeout_ms: u64,
}

impl Default for ElectionConfig {
    fn default() -> Self {
        Self {
            lease_ms: DEFAULT_LEASE_MS,
            renew_interval_ms: DEFAULT_RENEW_INTERVAL_MS,
            self_fence_ms: DEFAULT_SELF_FENCE_MS,
            step_down_timeout_ms: DEFAULT_STEP_DOWN_TIMEOUT_MS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MvccConfig {
    pub scan_batch: usize,
    pub scan_concurrency: usize,
    pub scan_window_ms: u64,
    pub compact_batch: usize,
    pub commit_cache_entries: usize,
    pub value_cache_bytes: usize,
}

impl Default for MvccConfig {
    fn default() -> Self {
        Self {
            scan_batch: DEFAULT_SCAN_BATCH,
            scan_concurrency: DEFAULT_SCAN_CONCURRENCY,
            scan_window_ms: DEFAULT_SCAN_WINDOW_MS,
            compact_batch: DEFAULT_COMPACT_BATCH,
            commit_cache_entries: DEFAULT_COMMIT_CACHE_ENTRIES,
            value_cache_bytes: DEFAULT_VALUE_CACHE_BYTES,
        }
    }
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeaseConfig {
    pub revoke_batch: usize,
    pub revoke_page_bytes: usize,
    pub scan_interval_ms: u64,
}

impl Default for LeaseConfig {
    fn default() -> Self {
        Self {
            revoke_batch: DEFAULT_REVOKE_BATCH,
            revoke_page_bytes: DEFAULT_REVOKE_PAGE_BYTES,
            scan_interval_ms: DEFAULT_SCAN_INTERVAL_MS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WatchConfig {
    pub broadcast_capacity: usize,
    pub page_bytes: usize,
    pub bucket_page: usize,
    pub sync_bucket_page: usize,
    pub metrics_interval_ms: u64,
    pub progress_interval_ms: u64,
    pub event_queue: usize,
    pub publish_buffer_bytes: usize,
    pub recent_bytes: usize,
    pub recent_max_pages: usize,
    pub publish_batch_ms: u64,
    pub publish_stall_ms: u64,
}

impl Default for WatchConfig {
    fn default() -> Self {
        Self {
            broadcast_capacity: DEFAULT_WATCH_BROADCAST_CAPACITY,
            page_bytes: DEFAULT_WATCH_PAGE_BYTES,
            bucket_page: DEFAULT_WATCH_BUCKET_PAGE,
            sync_bucket_page: DEFAULT_WATCH_SYNC_BUCKET_PAGE,
            metrics_interval_ms: DEFAULT_WATCH_METRICS_INTERVAL_MS,
            progress_interval_ms: DEFAULT_WATCH_PROGRESS_INTERVAL_MS,
            event_queue: DEFAULT_WATCH_EVENT_QUEUE,
            publish_buffer_bytes: DEFAULT_WATCH_PUBLISH_BUFFER_BYTES,
            recent_bytes: DEFAULT_WATCH_RECENT_BYTES,
            recent_max_pages: DEFAULT_WATCH_RECENT_MAX_PAGES,
            publish_batch_ms: DEFAULT_WATCH_PUBLISH_BATCH_MS,
            publish_stall_ms: DEFAULT_WATCH_PUBLISH_STALL_MS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    pub loss_drain_timeout_ms: u64,
    pub graceful_drain_timeout_ms: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            loss_drain_timeout_ms: DEFAULT_LOSS_DRAIN_TIMEOUT_MS,
            graceful_drain_timeout_ms: DEFAULT_GRACEFUL_DRAIN_TIMEOUT_MS,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub cluster_id: u64,
    pub listen_client: SocketAddr,
    pub listen_admin: Option<SocketAddr>,
    pub fdb: FdbConfig,
    pub election: ElectionConfig,
    pub mvcc: MvccConfig,
    pub compactor: CompactorConfig,
    pub lease: LeaseConfig,
    pub watch: WatchConfig,
    pub server: ServerConfig,
}

impl Config {
    pub fn load(text: &str) -> Result<Self, Error> {
        let file: ConfigFile = toml::from_str(text).map_err(|e| Error::Config(e.to_string()))?;
        let cfg = Self {
            cluster_id: file.cluster_id,
            listen_client: file.listen.client,
            listen_admin: file.listen.admin,
            fdb: FdbConfig {
                cluster_file: file.fdb.cluster_file,
                max_attempts: file.fdb.max_attempts,
                client_threads: file.fdb.client_threads,
                external_client_library: file.fdb.external_client_library,
                client_tmp_dir: file.fdb.client_tmp_dir,
            },
            election: file.election,
            mvcc: file.mvcc,
            compactor: file.compactor,
            lease: file.lease,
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
                self.fdb.max_attempts as u64,
                "fdb.max_attempts must be positive",
            ),
            (
                self.fdb.client_threads as u64,
                "fdb.client_threads must be positive",
            ),
            (
                self.election.renew_interval_ms,
                "election.renew_interval_ms must be positive",
            ),
            (
                self.election.step_down_timeout_ms,
                "election.step_down_timeout_ms must be positive",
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
                self.mvcc.scan_window_ms,
                "mvcc.scan_window_ms must be positive",
            ),
            (
                self.mvcc.compact_batch as u64,
                "mvcc.compact_batch must be positive",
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
                self.lease.revoke_batch as u64,
                "lease.revoke_batch must be positive",
            ),
            (
                self.lease.revoke_page_bytes as u64,
                "lease.revoke_page_bytes must be positive",
            ),
            (
                self.lease.scan_interval_ms,
                "lease.scan_interval_ms must be positive",
            ),
            (
                self.watch.broadcast_capacity as u64,
                "watch.broadcast_capacity must be positive",
            ),
            (
                self.watch.page_bytes as u64,
                "watch.page_bytes must be positive",
            ),
            (
                self.watch.bucket_page as u64,
                "watch.bucket_page must be positive",
            ),
            (
                self.watch.sync_bucket_page as u64,
                "watch.sync_bucket_page must be positive",
            ),
            (
                self.watch.metrics_interval_ms,
                "watch.metrics_interval_ms must be positive",
            ),
            (
                self.watch.progress_interval_ms,
                "watch.progress_interval_ms must be positive",
            ),
            (
                self.watch.event_queue as u64,
                "watch.event_queue must be positive",
            ),
            (
                self.watch.publish_buffer_bytes as u64,
                "watch.publish_buffer_bytes must be positive",
            ),
            (
                self.watch.publish_stall_ms,
                "watch.publish_stall_ms must be positive",
            ),
            (
                self.server.loss_drain_timeout_ms,
                "server.loss_drain_timeout_ms must be positive",
            ),
            (
                self.server.graceful_drain_timeout_ms,
                "server.graceful_drain_timeout_ms must be positive",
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
        if self.watch.publish_buffer_bytes < self.watch.page_bytes {
            return Err(Error::Invalid(
                "watch.publish_buffer_bytes must be at least page_bytes",
            ));
        }
        Ok(())
    }
}
