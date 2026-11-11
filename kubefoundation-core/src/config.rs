use std::net::SocketAddr;

use serde::Deserialize;

use crate::error::Error;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    listen: ListenFile,
    fdb: FdbFile,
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

#[derive(Debug, Clone)]
pub struct Config {
    pub listen_client: SocketAddr,
    pub cluster_file: String,
}

impl Config {
    pub fn load(text: &str) -> Result<Self, Error> {
        let file: ConfigFile =
            serde_yaml::from_str(text).map_err(|e| Error::Invalid(leak_invalid_config(e)))?;
        let cfg = Self {
            listen_client: file.listen.client,
            cluster_file: file.fdb.cluster_file,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), Error> {
        if self.cluster_file.trim().is_empty() {
            return Err(Error::Invalid("fdb.clusterFile must not be empty"));
        }
        Ok(())
    }
}

fn leak_invalid_config(e: serde_yaml::Error) -> &'static str {
    tracing::warn!("config parse failed without loading: {e}");
    "configuration file is invalid"
}
