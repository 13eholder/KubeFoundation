use std::net::SocketAddr;

use serde::Deserialize;

use crate::Error;

const DEFAULT_LEASE_MS: u64 = 6000;
const DEFAULT_RENEW_INTERVAL_MS: u64 = 1500;
const DEFAULT_SELF_FENCE_MS: u64 = 4500;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    cluster_id: u64,
    listen: ListenFile,
    fdb: FdbFile,
    #[serde(default)]
    election: ElectionFile,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListenFile {
    client: SocketAddr,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FdbFile {
    #[serde(rename = "clusterFile")]
    cluster_file: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ElectionFile {
    #[serde(default = "default_lease_ms")]
    lease_ms: u64,
    #[serde(default = "default_renew_interval_ms")]
    renew_interval_ms: u64,
    #[serde(default = "default_self_fence_ms")]
    self_fence_ms: u64,
}

impl Default for ElectionFile {
    fn default() -> Self {
        Self {
            lease_ms: DEFAULT_LEASE_MS,
            renew_interval_ms: DEFAULT_RENEW_INTERVAL_MS,
            self_fence_ms: DEFAULT_SELF_FENCE_MS,
        }
    }
}

fn default_lease_ms() -> u64 {
    DEFAULT_LEASE_MS
}

fn default_renew_interval_ms() -> u64 {
    DEFAULT_RENEW_INTERVAL_MS
}

fn default_self_fence_ms() -> u64 {
    DEFAULT_SELF_FENCE_MS
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

#[derive(Debug, Clone)]
pub struct Config {
    pub cluster_id: u64,
    pub listen_client: SocketAddr,
    pub cluster_file: String,
    pub election: ElectionConfig,
}

impl Config {
    pub fn load(text: &str) -> Result<Self, Error> {
        let file: ConfigFile =
            toml::from_str(text).map_err(|e| Error::Invalid(invalid_config(e)))?;
        let cfg = Self {
            cluster_id: file.cluster_id,
            listen_client: file.listen.client,
            cluster_file: file.fdb.cluster_file,
            election: ElectionConfig {
                lease_ms: file.election.lease_ms,
                renew_interval_ms: file.election.renew_interval_ms,
                self_fence_ms: file.election.self_fence_ms,
            },
        };
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), Error> {
        if self.cluster_id == 0 {
            return Err(Error::Invalid("cluster_id must not be zero"));
        }
        if self.cluster_file.trim().is_empty() {
            return Err(Error::Invalid("fdb.clusterFile must not be empty"));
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
        Ok(())
    }
}

fn invalid_config(e: toml::de::Error) -> &'static str {
    tracing::warn!("config parse failed without loading: {e}");
    "configuration file is invalid"
}
