// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use kubefoundation_proto::etcdserverpb::maintenance_server::Maintenance;
use kubefoundation_proto::etcdserverpb::{
    AlarmRequest, AlarmResponse, DefragmentRequest, DefragmentResponse, DowngradeRequest,
    DowngradeResponse, HashKvRequest, HashKvResponse, HashRequest, HashResponse, MoveLeaderRequest,
    MoveLeaderResponse, SnapshotRequest, SnapshotResponse, StatusRequest, StatusResponse,
};
use tonic::{Request, Response, Status};

use super::{HeaderCtx, into_status, unary};
use crate::Error;
use crate::mvcc::Mvcc;

/// tonic gRPC implementation of `etcdserverpb.Maintenance`.
///
/// Supports `Status` only (reporting version `"3.6.5"` and FDB estimated subspace size);
/// rejects all other maintenance RPCs with `Unimplemented`.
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
        unary("status", async {
            let (revision, size) = self.mvcc.status().await?;
            let header = self.header.header(revision);
            Ok(StatusResponse {
                leader: header.member_id,
                raft_term: header.raft_term,
                raft_index: revision.max(0) as u64,
                header: Some(header),
                version: "3.6.5".into(),
                db_size: size,
                ..Default::default()
            })
        })
        .await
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
