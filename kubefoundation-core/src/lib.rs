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
mod rev;
mod service;
mod store;
mod watcher;

pub use backend::{Backend, ClusterSession};
pub use command::{CasTxn, Compare, Mutation, RangeQuery};
pub use config::{Config, ElectionConfig};
pub use error::Error;
pub use service::{KvService, LeaseService, MaintenanceService, WatchService, to_cas, to_query};
pub use store::fast_path_counter;
