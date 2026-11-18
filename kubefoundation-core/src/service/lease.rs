use std::sync::Arc;

use kubefoundation_proto::etcdserverpb::lease_server::Lease;
use kubefoundation_proto::etcdserverpb::{
    LeaseGrantRequest, LeaseGrantResponse, LeaseKeepAliveRequest, LeaseKeepAliveResponse,
    LeaseLeasesRequest, LeaseLeasesResponse, LeaseRevokeRequest, LeaseRevokeResponse,
    LeaseTimeToLiveRequest, LeaseTimeToLiveResponse,
};
use tonic::{Request, Response, Status, Streaming};

use super::HeaderCtx;
use crate::Error;
use crate::store::Store;

pub struct LeaseService {
    store: Arc<Store>,
    header: HeaderCtx,
}

impl LeaseService {
    pub(crate) fn new(store: Arc<Store>, header: HeaderCtx) -> Self {
        Self { store, header }
    }
}

#[tonic::async_trait]
impl Lease for LeaseService {
    type LeaseKeepAliveStream = futures::stream::Empty<Result<LeaseKeepAliveResponse, Status>>;

    async fn lease_grant(
        &self,
        request: Request<LeaseGrantRequest>,
    ) -> Result<Response<LeaseGrantResponse>, Status> {
        let request = request.into_inner();
        if request.id != 0 {
            return Err(Error::Unsupported("explicit lease ID is not supported").into());
        }
        let (id, ttl) = self.store.grant_lease(request.ttl).await?;
        Ok(Response::new(LeaseGrantResponse {
            header: Some(self.header.header(id)),
            id,
            ttl,
            error: String::new(),
        }))
    }

    async fn lease_revoke(
        &self,
        _request: Request<LeaseRevokeRequest>,
    ) -> Result<Response<LeaseRevokeResponse>, Status> {
        Err(Error::Unsupported("LeaseRevoke is not supported").into())
    }

    async fn lease_keep_alive(
        &self,
        _request: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Result<Response<Self::LeaseKeepAliveStream>, Status> {
        Err(Error::Unsupported("LeaseKeepAlive is not supported").into())
    }

    async fn lease_time_to_live(
        &self,
        _request: Request<LeaseTimeToLiveRequest>,
    ) -> Result<Response<LeaseTimeToLiveResponse>, Status> {
        Err(Error::Unsupported("LeaseTimeToLive is not supported").into())
    }

    async fn lease_leases(
        &self,
        _request: Request<LeaseLeasesRequest>,
    ) -> Result<Response<LeaseLeasesResponse>, Status> {
        Err(Error::Unsupported("LeaseLeases is not supported").into())
    }
}
