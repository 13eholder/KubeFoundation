// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Core storage, election, Watch, and gRPC service engine for KubeFoundation.
//!
//! Implements the etcd v3.6.5 protocol subset required by Kubernetes v1.35.5 over FoundationDB 7.3.
//! Internal modules remain private; external callers interact solely through the re-exported
//! facade types ([`ClusterSession`], [`Backend`], [`AdminProbe`], [`Config`], [`Error`],
//! [`register_metric_descriptions`], [`shutdown`], and the four tonic gRPC services).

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
pub use fdb::shutdown;
pub use metrics::register_metric_descriptions;
pub use service::{KvService, LeaseService, MaintenanceService, WatchService};
