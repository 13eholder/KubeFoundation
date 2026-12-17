// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

#![deny(unreachable_pub)]

mod backend;
mod cluster_meta;
mod command;
mod commit;
mod compactor;
mod config;
mod election;
mod error;
mod fdb;
mod layout;
mod lessor;
mod metrics;
mod mvcc;
mod rev;
mod service;
mod util;
mod watcher;

pub use backend::{AdminProbe, Backend, ClusterSession};
pub use config::{
    CompactorConfig, Config, ElectionConfig, FdbConfig, MvccConfig, ServerConfig, WatchConfig,
};
pub use error::Error;
pub use metrics::register_metric_descriptions;
pub use service::{KvService, LeaseService, MaintenanceService, WatchService};
