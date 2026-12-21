// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! tonic gRPC protocol adapters for etcd v3.6.5 `KV`, `Lease`, `Watch`, and `Maintenance`.
//!
//! Sole layer depending on `kubefoundation-proto` and `tonic`; validates request shapes,
//! converts to internal domain commands, and maps [`Error`] to etcd-compatible gRPC statuses.

mod error;
mod kv;
mod lease;
mod maintenance;
mod watch;

use error::{into_status, status_code_label};
use kubefoundation_proto::etcdserverpb::ResponseHeader;
use kubefoundation_proto::mvccpb;
pub use kv::KvService;
pub use lease::LeaseService;
pub use maintenance::MaintenanceService;
use tokio::time::Instant;
use tonic::{Response, Status};
pub use watch::WatchService;

use crate::Error;
use crate::command::KeyValue;
use crate::metrics::record_grpc_request;

async fn unary<T>(
    method: &'static str,
    call: impl Future<Output = Result<T, Error>>,
) -> Result<Response<T>, Status> {
    let started = Instant::now();
    let result = call.await.map_err(into_status);
    let code = match &result {
        Ok(_) => "ok",
        Err(status) => status_code_label(status.code()),
    };
    record_grpc_request(method, code, started.elapsed());
    result.map(Response::new)
}

#[derive(Clone, Copy)]
pub(crate) struct HeaderCtx {
    cluster_id: u64,
    member_id: u64,
    raft_term: u64,
}

impl HeaderCtx {
    pub(crate) fn new(cluster_id: u64, epoch: u64) -> Self {
        Self {
            cluster_id,
            member_id: epoch,
            raft_term: epoch,
        }
    }

    pub(crate) fn header(self, revision: i64) -> ResponseHeader {
        ResponseHeader {
            cluster_id: self.cluster_id,
            member_id: self.member_id,
            revision,
            raft_term: self.raft_term,
        }
    }
}

pub(super) fn into_proto_kv(kv: KeyValue) -> mvccpb::KeyValue {
    mvccpb::KeyValue {
        key: kv.key,
        create_revision: kv.create_revision,
        mod_revision: kv.mod_revision,
        version: kv.version,
        value: kv.value,
        lease: kv.lease,
    }
}

#[cfg(test)]
#[path = "../tests/unit/error.rs"]
mod error_tests;

#[cfg(test)]
#[path = "../tests/unit/service.rs"]
mod service_tests;
