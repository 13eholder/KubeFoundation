#![deny(unreachable_pub)]

mod backend;
mod command;
mod compactor;
mod config;
mod error;
mod fdb;
mod layout;
mod lessor;
mod rev;
mod service;
mod store;
mod watcher;

pub use backend::Backend;
pub use command::{CasTxn, Compare, Mutation, RangeQuery};
pub use config::Config;
pub use error::Error;
pub use service::{KvService, LeaseService, MaintenanceService, WatchService, to_cas, to_query};
pub use store::fast_path_resource;
