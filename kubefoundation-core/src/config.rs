use std::net::SocketAddr;

use serde::Deserialize;

use crate::error::Error;
use crate::layout::MAX_KEY_BYTES;
use crate::value::MAX_VALUE_BYTES;

pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 67_108_864;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    listen: ListenFile,
    fdb: FdbFile,
    #[serde(default)]
    list: ListFile,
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
struct ListFile {
    #[serde(rename = "maxResponseBytes", default = "default_max_response")]
    max_response_bytes: usize,
}

impl Default for ListFile {
    fn default() -> Self {
        Self {
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }
}

fn default_max_response() -> usize {
    DEFAULT_MAX_RESPONSE_BYTES
}

#[derive(Debug, Clone)]
pub struct Config {
    pub listen_client: SocketAddr,
    pub cluster_file: String,
    pub max_response_bytes: usize,
}

impl Config {
    pub fn load(text: &str) -> Result<Self, Error> {
        let file: ConfigFile =
            serde_yaml::from_str(text).map_err(|e| Error::Invalid(leak_invalid_config(e)))?;
        let cfg = Self {
            listen_client: file.listen.client,
            cluster_file: file.fdb.cluster_file,
            max_response_bytes: file.list.max_response_bytes,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), Error> {
        if self.cluster_file.trim().is_empty() {
            return Err(Error::Invalid("fdb.clusterFile must not be empty"));
        }
        if self.max_response_bytes < MAX_VALUE_BYTES + MAX_KEY_BYTES + 1024 {
            return Err(Error::Invalid(
                "list.maxResponseBytes must cover a single maximum kv entry",
            ));
        }
        Ok(())
    }
}

fn leak_invalid_config(e: serde_yaml::Error) -> &'static str {
    tracing::warn!("config parse failed without loading: {e}");
    "configuration file is invalid"
}
