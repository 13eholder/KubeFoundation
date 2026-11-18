use std::net::SocketAddr;

use serde::Deserialize;

use crate::Error;

const DEFAULT_FDB_MAX_ATTEMPTS: usize = 6;

const DEFAULT_LEASE_MS: u64 = 6000;
const DEFAULT_RENEW_INTERVAL_MS: u64 = 1500;
const DEFAULT_SELF_FENCE_MS: u64 = 4500;
const DEFAULT_STEP_DOWN_TIMEOUT_MS: u64 = 1000;

const DEFAULT_SCAN_BATCH: usize = 256;
const DEFAULT_SCAN_CONCURRENCY: usize = 8;
const DEFAULT_COMPACT_BATCH: usize = 64;
const DEFAULT_REAP_INTERVAL_MS: u64 = 500;

const DEFAULT_WATCH_CACHE_BYTES: usize = 1 << 30;
const DEFAULT_WATCH_PAGE_BYTES: usize = 1024 * 1024;
const DEFAULT_WATCH_BUCKET_PAGE: usize = 16;
const DEFAULT_WATCH_POLL_INTERVAL_MS: u64 = 100;
const DEFAULT_WATCH_PROGRESS_INTERVAL_MS: u64 = 10_000;
const DEFAULT_WATCH_EVENT_QUEUE: usize = 1024;
const DEFAULT_WATCH_OUTPUT_QUEUE: usize = 1024;

const DEFAULT_LOSS_DRAIN_TIMEOUT_MS: u64 = 250;
const DEFAULT_GRACEFUL_DRAIN_TIMEOUT_MS: u64 = 5000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    cluster_id: u64,
    listen: ListenFile,
    fdb: FdbFile,
    #[serde(default)]
    election: ElectionFile,
    #[serde(default)]
    store: StoreFile,
    #[serde(default)]
    watch: WatchFile,
    #[serde(default)]
    server: ServerFile,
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
    #[serde(rename = "clusterFile")]
    cluster_file: String,
    max_attempts: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ElectionFile {
    lease_ms: Option<u64>,
    renew_interval_ms: Option<u64>,
    self_fence_ms: Option<u64>,
    step_down_timeout_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreFile {
    scan_batch: Option<usize>,
    scan_concurrency: Option<usize>,
    compact_batch: Option<usize>,
    reap_interval_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct WatchFile {
    cache_bytes: Option<usize>,
    page_bytes: Option<usize>,
    bucket_page: Option<usize>,
    poll_interval_ms: Option<u64>,
    progress_interval_ms: Option<u64>,
    event_queue: Option<usize>,
    output_queue: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    loss_drain_timeout_ms: Option<u64>,
    graceful_drain_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FdbConfig {
    pub max_attempts: usize,
}

impl Default for FdbConfig {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_FDB_MAX_ATTEMPTS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreConfig {
    pub scan_batch: usize,
    pub scan_concurrency: usize,
    pub compact_batch: usize,
    pub reap_interval_ms: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            scan_batch: DEFAULT_SCAN_BATCH,
            scan_concurrency: DEFAULT_SCAN_CONCURRENCY,
            compact_batch: DEFAULT_COMPACT_BATCH,
            reap_interval_ms: DEFAULT_REAP_INTERVAL_MS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchConfig {
    pub cache_bytes: usize,
    pub page_bytes: usize,
    pub bucket_page: usize,
    pub poll_interval_ms: u64,
    pub progress_interval_ms: u64,
    pub event_queue: usize,
    pub output_queue: usize,
}

impl Default for WatchConfig {
    fn default() -> Self {
        Self {
            cache_bytes: DEFAULT_WATCH_CACHE_BYTES,
            page_bytes: DEFAULT_WATCH_PAGE_BYTES,
            bucket_page: DEFAULT_WATCH_BUCKET_PAGE,
            poll_interval_ms: DEFAULT_WATCH_POLL_INTERVAL_MS,
            progress_interval_ms: DEFAULT_WATCH_PROGRESS_INTERVAL_MS,
            event_queue: DEFAULT_WATCH_EVENT_QUEUE,
            output_queue: DEFAULT_WATCH_OUTPUT_QUEUE,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    pub cluster_file: String,
    pub fdb: FdbConfig,
    pub election: ElectionConfig,
    pub store: StoreConfig,
    pub watch: WatchConfig,
    pub server: ServerConfig,
}

impl Config {
    pub fn load(text: &str) -> Result<Self, Error> {
        let file: ConfigFile =
            toml::from_str(text).map_err(|e| Error::Invalid(invalid_config(e)))?;
        let fdb_defaults = FdbConfig::default();
        let election_defaults = ElectionConfig::default();
        let store_defaults = StoreConfig::default();
        let watch_defaults = WatchConfig::default();
        let server_defaults = ServerConfig::default();
        let cfg = Self {
            cluster_id: file.cluster_id,
            listen_client: file.listen.client,
            listen_admin: file.listen.admin,
            cluster_file: file.fdb.cluster_file,
            fdb: FdbConfig {
                max_attempts: file.fdb.max_attempts.unwrap_or(fdb_defaults.max_attempts),
            },
            election: ElectionConfig {
                lease_ms: file.election.lease_ms.unwrap_or(election_defaults.lease_ms),
                renew_interval_ms: file
                    .election
                    .renew_interval_ms
                    .unwrap_or(election_defaults.renew_interval_ms),
                self_fence_ms: file
                    .election
                    .self_fence_ms
                    .unwrap_or(election_defaults.self_fence_ms),
                step_down_timeout_ms: file
                    .election
                    .step_down_timeout_ms
                    .unwrap_or(election_defaults.step_down_timeout_ms),
            },
            store: StoreConfig {
                scan_batch: file.store.scan_batch.unwrap_or(store_defaults.scan_batch),
                scan_concurrency: file
                    .store
                    .scan_concurrency
                    .unwrap_or(store_defaults.scan_concurrency),
                compact_batch: file
                    .store
                    .compact_batch
                    .unwrap_or(store_defaults.compact_batch),
                reap_interval_ms: file
                    .store
                    .reap_interval_ms
                    .unwrap_or(store_defaults.reap_interval_ms),
            },
            watch: WatchConfig {
                cache_bytes: file.watch.cache_bytes.unwrap_or(watch_defaults.cache_bytes),
                page_bytes: file.watch.page_bytes.unwrap_or(watch_defaults.page_bytes),
                bucket_page: file.watch.bucket_page.unwrap_or(watch_defaults.bucket_page),
                poll_interval_ms: file
                    .watch
                    .poll_interval_ms
                    .unwrap_or(watch_defaults.poll_interval_ms),
                progress_interval_ms: file
                    .watch
                    .progress_interval_ms
                    .unwrap_or(watch_defaults.progress_interval_ms),
                event_queue: file.watch.event_queue.unwrap_or(watch_defaults.event_queue),
                output_queue: file
                    .watch
                    .output_queue
                    .unwrap_or(watch_defaults.output_queue),
            },
            server: ServerConfig {
                loss_drain_timeout_ms: file
                    .server
                    .loss_drain_timeout_ms
                    .unwrap_or(server_defaults.loss_drain_timeout_ms),
                graceful_drain_timeout_ms: file
                    .server
                    .graceful_drain_timeout_ms
                    .unwrap_or(server_defaults.graceful_drain_timeout_ms),
            },
        };
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), Error> {
        if self.cluster_id == 0 {
            return Err(Error::Invalid("cluster_id must not be zero"));
        }
        if self.listen_admin == Some(self.listen_client) {
            return Err(Error::Invalid(
                "listen.admin must differ from listen.client",
            ));
        }
        if self.cluster_file.trim().is_empty() {
            return Err(Error::Invalid("fdb.clusterFile must not be empty"));
        }
        if self.fdb.max_attempts == 0 {
            return Err(Error::Invalid("fdb.max_attempts must be positive"));
        }
        if self.election.renew_interval_ms == 0 {
            return Err(Error::Invalid(
                "election.renew_interval_ms must be positive",
            ));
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
        if self.election.step_down_timeout_ms == 0 {
            return Err(Error::Invalid(
                "election.step_down_timeout_ms must be positive",
            ));
        }
        if self.store.scan_batch == 0 {
            return Err(Error::Invalid("store.scan_batch must be positive"));
        }
        if self.store.scan_concurrency == 0 {
            return Err(Error::Invalid("store.scan_concurrency must be positive"));
        }
        if self.store.compact_batch == 0 {
            return Err(Error::Invalid("store.compact_batch must be positive"));
        }
        if self.store.reap_interval_ms == 0 {
            return Err(Error::Invalid("store.reap_interval_ms must be positive"));
        }
        if self.watch.cache_bytes == 0 {
            return Err(Error::Invalid("watch.cache_bytes must be positive"));
        }
        if self.watch.page_bytes == 0 {
            return Err(Error::Invalid("watch.page_bytes must be positive"));
        }
        if self.watch.bucket_page == 0 {
            return Err(Error::Invalid("watch.bucket_page must be positive"));
        }
        if self.watch.poll_interval_ms == 0 {
            return Err(Error::Invalid("watch.poll_interval_ms must be positive"));
        }
        if self.watch.progress_interval_ms == 0 {
            return Err(Error::Invalid(
                "watch.progress_interval_ms must be positive",
            ));
        }
        if self.watch.event_queue == 0 {
            return Err(Error::Invalid("watch.event_queue must be positive"));
        }
        if self.watch.output_queue == 0 {
            return Err(Error::Invalid("watch.output_queue must be positive"));
        }
        if self.server.loss_drain_timeout_ms == 0 {
            return Err(Error::Invalid(
                "server.loss_drain_timeout_ms must be positive",
            ));
        }
        if self.server.graceful_drain_timeout_ms == 0 {
            return Err(Error::Invalid(
                "server.graceful_drain_timeout_ms must be positive",
            ));
        }
        Ok(())
    }
}

fn invalid_config(e: toml::de::Error) -> &'static str {
    tracing::warn!("config parse failed without loading: {e}");
    "configuration file is invalid"
}
