#![deny(unreachable_pub)]

mod backend;
mod cluster_meta;
mod command;
mod config;
mod election;
mod error;
mod fdb;
mod fence;
mod layout;
mod metrics;
mod rev;
mod service;
mod store;
mod util;
mod watcher;

pub use backend::{AdminProbe, Backend, ClusterSession};
pub use command::{CasTxn, Compare, Mutation, RangeQuery};
pub use config::{Config, ElectionConfig, FdbConfig, ServerConfig, StoreConfig, WatchConfig};
pub use error::Error;
pub use metrics::register_metric_descriptions;
pub use service::{KvService, LeaseService, MaintenanceService, WatchService, to_cas, to_query};
pub use store::fast_path_counter;
