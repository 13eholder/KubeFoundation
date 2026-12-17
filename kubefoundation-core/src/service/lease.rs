// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use kubefoundation_proto::etcdserverpb::lease_server::Lease;
use kubefoundation_proto::etcdserverpb::{
    LeaseGrantRequest, LeaseGrantResponse, LeaseKeepAliveRequest, LeaseKeepAliveResponse,
    LeaseLeasesRequest, LeaseLeasesResponse, LeaseRevokeRequest, LeaseRevokeResponse,
    LeaseTimeToLiveRequest, LeaseTimeToLiveResponse,
};
use tokio::time::Instant;
use tonic::{Request, Response, Status, Streaming};

use super::{HeaderCtx, into_status, status_code_label};
use crate::Error;
use crate::lessor::Lessor;
use crate::metrics::record_grpc_request;

pub struct LeaseService {
    lessor: Arc<Lessor>,
    header: HeaderCtx,
}

impl LeaseService {
    pub(crate) fn new(lessor: Arc<Lessor>, header: HeaderCtx) -> Self {
        Self { lessor, header }
    }
}

#[tonic::async_trait]
impl Lease for LeaseService {
    type LeaseKeepAliveStream = futures::stream::Empty<Result<LeaseKeepAliveResponse, Status>>;

    async fn lease_grant(
        &self,
        request: Request<LeaseGrantRequest>,
    ) -> Result<Response<LeaseGrantResponse>, Status> {
        let started = Instant::now();
        let request = request.into_inner();
        let res = if request.id != 0 {
            Err(into_status(Error::Unsupported(
                "explicit lease ID is not supported",
            )))
        } else {
            self.lessor
                .grant(request.ttl)
                .await
                .map(|(id, ttl)| LeaseGrantResponse {
                    header: Some(self.header.header(id)),
                    id,
                    ttl,
                    error: String::new(),
                })
                .map_err(into_status)
        };
        let code = match &res {
            Ok(_) => "ok",
            Err(status) => status_code_label(status.code()),
        };
        record_grpc_request("lease_grant", code, started.elapsed());
        res.map(Response::new)
    }

    async fn lease_revoke(
        &self,
        _request: Request<LeaseRevokeRequest>,
    ) -> Result<Response<LeaseRevokeResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "LeaseRevoke is not supported",
        )))
    }

    async fn lease_keep_alive(
        &self,
        _request: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Result<Response<Self::LeaseKeepAliveStream>, Status> {
        Err(into_status(Error::Unsupported(
            "LeaseKeepAlive is not supported",
        )))
    }

    async fn lease_time_to_live(
        &self,
        _request: Request<LeaseTimeToLiveRequest>,
    ) -> Result<Response<LeaseTimeToLiveResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "LeaseTimeToLive is not supported",
        )))
    }

    async fn lease_leases(
        &self,
        _request: Request<LeaseLeasesRequest>,
    ) -> Result<Response<LeaseLeasesResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "LeaseLeases is not supported",
        )))
    }
}
