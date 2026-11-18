#![deny(unreachable_pub)]

mod backend;
mod command;
mod compactor;
mod config;
mod election;
mod error;
mod fdb;
mod layout;
mod lessor;
mod metrics;
mod rev;
mod service;
mod store;
mod watcher;

pub use backend::{AdminProbe, Backend, ClusterSession};
use bytes::Bytes;
pub use command::{CasTxn, Compare, Mutation, RangeQuery};
pub use config::{Config, ElectionConfig, FdbConfig, ServerConfig, StoreConfig, WatchConfig};
pub use error::Error;
pub use metrics::register_metric_descriptions;
pub use service::{KvService, LeaseService, MaintenanceService, WatchService, to_cas, to_query};
pub use store::fast_path_counter;

pub(crate) fn continue_key(key: &[u8]) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    Bytes::from(next)
}
