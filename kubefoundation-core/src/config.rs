use std::net::SocketAddr;

use serde::Deserialize;

use crate::Error;

const DEFAULT_FDB_MAX_ATTEMPTS: usize = 6;

const DEFAULT_LEASE_MS: u64 = 15_000;
const DEFAULT_RENEW_INTERVAL_MS: u64 = 3000;
const DEFAULT_SELF_FENCE_MS: u64 = 12_000;
const DEFAULT_STEP_DOWN_TIMEOUT_MS: u64 = 1000;

const DEFAULT_SCAN_BATCH: usize = 1000;
const DEFAULT_SCAN_CONCURRENCY: usize = 256;
const DEFAULT_COMPACT_BATCH: usize = 64;
const DEFAULT_COMPACTOR_INTERVAL_MS: u64 = 300_000;
const DEFAULT_COMPACTOR_CONCURRENCY: usize = 8;
const DEFAULT_REVOKE_BATCH: usize = 1000;
const DEFAULT_RECONCILE_INTERVAL_MS: u64 = 60_000;
const DEFAULT_RECEIPT_GC_INTERVAL_MS: u64 = 500;

const DEFAULT_WATCH_BROADCAST_CAPACITY: usize = 64;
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
    election: ElectionConfig,
    #[serde(default)]
    mvcc: MvccConfig,
    #[serde(default)]
    compactor: CompactorConfig,
    #[serde(default)]
    lease: LeaseConfig,
    #[serde(default)]
    receipt: ReceiptConfig,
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
    #[serde(rename = "clusterFile")]
    cluster_file: String,
    max_attempts: Option<usize>,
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
    pub compact_batch: usize,
}

impl Default for MvccConfig {
    fn default() -> Self {
        Self {
            scan_batch: DEFAULT_SCAN_BATCH,
            scan_concurrency: DEFAULT_SCAN_CONCURRENCY,
            compact_batch: DEFAULT_COMPACT_BATCH,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompactorConfig {
    pub interval_ms: u64,
    pub concurrency: usize,
}

impl Default for CompactorConfig {
    fn default() -> Self {
        Self {
            interval_ms: DEFAULT_COMPACTOR_INTERVAL_MS,
            concurrency: DEFAULT_COMPACTOR_CONCURRENCY,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LeaseConfig {
    pub revoke_batch: usize,
    pub reconcile_interval_ms: u64,
}

impl Default for LeaseConfig {
    fn default() -> Self {
        Self {
            revoke_batch: DEFAULT_REVOKE_BATCH,
            reconcile_interval_ms: DEFAULT_RECONCILE_INTERVAL_MS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReceiptConfig {
    pub gc_interval_ms: u64,
}

impl Default for ReceiptConfig {
    fn default() -> Self {
        Self {
            gc_interval_ms: DEFAULT_RECEIPT_GC_INTERVAL_MS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WatchConfig {
    pub broadcast_capacity: usize,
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
            broadcast_capacity: DEFAULT_WATCH_BROADCAST_CAPACITY,
            page_bytes: DEFAULT_WATCH_PAGE_BYTES,
            bucket_page: DEFAULT_WATCH_BUCKET_PAGE,
            poll_interval_ms: DEFAULT_WATCH_POLL_INTERVAL_MS,
            progress_interval_ms: DEFAULT_WATCH_PROGRESS_INTERVAL_MS,
            event_queue: DEFAULT_WATCH_EVENT_QUEUE,
            output_queue: DEFAULT_WATCH_OUTPUT_QUEUE,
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
    pub cluster_file: String,
    pub fdb: FdbConfig,
    pub election: ElectionConfig,
    pub mvcc: MvccConfig,
    pub compactor: CompactorConfig,
    pub lease: LeaseConfig,
    pub receipt: ReceiptConfig,
    pub watch: WatchConfig,
    pub server: ServerConfig,
}

impl Config {
    pub fn load(text: &str) -> Result<Self, Error> {
        let file: ConfigFile =
            toml::from_str(text).map_err(|e| Error::Invalid(invalid_config(e)))?;
        let fdb_defaults = FdbConfig::default();
        let cfg = Self {
            cluster_id: file.cluster_id,
            listen_client: file.listen.client,
            listen_admin: file.listen.admin,
            cluster_file: file.fdb.cluster_file,
            fdb: FdbConfig {
                max_attempts: file.fdb.max_attempts.unwrap_or(fdb_defaults.max_attempts),
            },
            election: file.election,
            mvcc: file.mvcc,
            compactor: file.compactor,
            lease: file.lease,
            receipt: file.receipt,
            watch: file.watch,
            server: file.server,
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
        if self.mvcc.scan_batch == 0 {
            return Err(Error::Invalid("mvcc.scan_batch must be positive"));
        }
        if self.mvcc.scan_concurrency == 0 {
            return Err(Error::Invalid("mvcc.scan_concurrency must be positive"));
        }
        if self.mvcc.compact_batch == 0 {
            return Err(Error::Invalid("mvcc.compact_batch must be positive"));
        }
        if self.compactor.interval_ms == 0 {
            return Err(Error::Invalid("compactor.interval_ms must be positive"));
        }
        if self.compactor.concurrency == 0 {
            return Err(Error::Invalid("compactor.concurrency must be positive"));
        }
        if self.lease.revoke_batch == 0 {
            return Err(Error::Invalid("lease.revoke_batch must be positive"));
        }
        if self.lease.reconcile_interval_ms == 0 {
            return Err(Error::Invalid(
                "lease.reconcile_interval_ms must be positive",
            ));
        }
        if self.receipt.gc_interval_ms == 0 {
            return Err(Error::Invalid("receipt.gc_interval_ms must be positive"));
        }
        if self.watch.broadcast_capacity == 0 {
            return Err(Error::Invalid("watch.broadcast_capacity must be positive"));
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
