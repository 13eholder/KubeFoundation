use kubefoundation_proto::etcdserverpb::maintenance_server::Maintenance;
use kubefoundation_proto::etcdserverpb::{
    AlarmRequest, AlarmResponse, DefragmentRequest, DefragmentResponse, DowngradeRequest,
    DowngradeResponse, HashKvRequest, HashKvResponse, HashRequest, HashResponse, MoveLeaderRequest,
    MoveLeaderResponse, SnapshotRequest, SnapshotResponse, StatusRequest, StatusResponse,
};
use tonic::{Request, Response, Status};

use super::HeaderCtx;
use crate::Error;
use crate::fdb::Fdb;
use crate::layout::Layout;
use crate::rev::RevisionCodec;
use crate::store::storage_status;

pub struct MaintenanceService {
    db: Fdb,
    layout: Layout,
    codec: RevisionCodec,
    header: HeaderCtx,
}

impl MaintenanceService {
    pub(crate) fn new(db: Fdb, layout: Layout, codec: RevisionCodec, header: HeaderCtx) -> Self {
        Self {
            db,
            layout,
            codec,
            header,
        }
    }
}

#[tonic::async_trait]
impl Maintenance for MaintenanceService {
    type SnapshotStream = futures::stream::Empty<Result<SnapshotResponse, Status>>;

    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        let (revision, size) = storage_status(&self.db, &self.layout, &self.codec).await?;
        Ok(Response::new(StatusResponse {
            header: Some(self.header.header(revision)),
            version: "3.6.5".into(),
            db_size: size,
            db_size_in_use: size,
            raft_term: self.header.raft_term(),
            ..Default::default()
        }))
    }

    async fn alarm(&self, _: Request<AlarmRequest>) -> Result<Response<AlarmResponse>, Status> {
        Err(Error::Unsupported("Alarm is not supported").into())
    }

    async fn defragment(
        &self,
        _: Request<DefragmentRequest>,
    ) -> Result<Response<DefragmentResponse>, Status> {
        Err(Error::Unsupported("Defragment is not supported").into())
    }

    async fn hash(&self, _: Request<HashRequest>) -> Result<Response<HashResponse>, Status> {
        Err(Error::Unsupported("Hash is not supported").into())
    }

    async fn hash_kv(&self, _: Request<HashKvRequest>) -> Result<Response<HashKvResponse>, Status> {
        Err(Error::Unsupported("HashKV is not supported").into())
    }

    async fn snapshot(
        &self,
        _: Request<SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        Err(Error::Unsupported("Snapshot is not supported").into())
    }

    async fn move_leader(
        &self,
        _: Request<MoveLeaderRequest>,
    ) -> Result<Response<MoveLeaderResponse>, Status> {
        Err(Error::Unsupported("MoveLeader is not supported").into())
    }

    async fn downgrade(
        &self,
        _: Request<DowngradeRequest>,
    ) -> Result<Response<DowngradeResponse>, Status> {
        Err(Error::Unsupported("Downgrade is not supported").into())
    }
}
