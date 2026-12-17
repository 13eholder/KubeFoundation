// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use kubefoundation_proto::etcdserverpb::maintenance_server::Maintenance;
use kubefoundation_proto::etcdserverpb::{
    AlarmRequest, AlarmResponse, DefragmentRequest, DefragmentResponse, DowngradeRequest,
    DowngradeResponse, HashKvRequest, HashKvResponse, HashRequest, HashResponse, MoveLeaderRequest,
    MoveLeaderResponse, SnapshotRequest, SnapshotResponse, StatusRequest, StatusResponse,
};
use tokio::time::Instant;
use tonic::{Request, Response, Status};

use super::{HeaderCtx, into_status, status_code_label};
use crate::Error;
use crate::metrics::record_grpc_request;
use crate::mvcc::Mvcc;

pub struct MaintenanceService {
    mvcc: Arc<Mvcc>,
    header: HeaderCtx,
}

impl MaintenanceService {
    pub(crate) fn new(mvcc: Arc<Mvcc>, header: HeaderCtx) -> Self {
        Self { mvcc, header }
    }
}

#[tonic::async_trait]
impl Maintenance for MaintenanceService {
    type SnapshotStream = futures::stream::Empty<Result<SnapshotResponse, Status>>;

    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        let started = Instant::now();
        let res = self
            .mvcc
            .status()
            .await
            .map(|(revision, size)| {
                let header = self.header.header(revision);
                StatusResponse {
                    leader: header.member_id,
                    raft_term: header.raft_term,
                    raft_index: revision.max(0) as u64,
                    header: Some(header),
                    version: "3.6.5".into(),
                    db_size: size,
                    ..Default::default()
                }
            })
            .map_err(into_status);
        let code = match &res {
            Ok(_) => "ok",
            Err(status) => status_code_label(status.code()),
        };
        record_grpc_request("status", code, started.elapsed());
        res.map(Response::new)
    }

    async fn alarm(&self, _: Request<AlarmRequest>) -> Result<Response<AlarmResponse>, Status> {
        Err(into_status(Error::Unsupported("Alarm is not supported")))
    }

    async fn defragment(
        &self,
        _: Request<DefragmentRequest>,
    ) -> Result<Response<DefragmentResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "Defragment is not supported",
        )))
    }

    async fn hash(&self, _: Request<HashRequest>) -> Result<Response<HashResponse>, Status> {
        Err(into_status(Error::Unsupported("Hash is not supported")))
    }

    async fn hash_kv(&self, _: Request<HashKvRequest>) -> Result<Response<HashKvResponse>, Status> {
        Err(into_status(Error::Unsupported("HashKV is not supported")))
    }

    async fn snapshot(
        &self,
        _: Request<SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        Err(into_status(Error::Unsupported("Snapshot is not supported")))
    }

    async fn move_leader(
        &self,
        _: Request<MoveLeaderRequest>,
    ) -> Result<Response<MoveLeaderResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "MoveLeader is not supported",
        )))
    }

    async fn downgrade(
        &self,
        _: Request<DowngradeRequest>,
    ) -> Result<Response<DowngradeResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "Downgrade is not supported",
        )))
    }
}
