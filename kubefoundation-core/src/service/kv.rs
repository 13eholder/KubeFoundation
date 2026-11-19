use std::sync::Arc;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::kv_server::Kv;
use kubefoundation_proto::etcdserverpb::range_request::{SortOrder, SortTarget};
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::response_op::Response as OpResponse;
use kubefoundation_proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, Compare as ProtoCompare, DeleteRangeRequest,
    DeleteRangeResponse, PutRequest, PutResponse, RangeRequest, RangeResponse, ResponseHeader,
    ResponseOp, TxnRequest, TxnResponse,
};
use tonic::codegen::async_trait;
use tonic::{Request, Response, Status};

use super::{HeaderCtx, into_proto_kv, into_status, to_status};
use crate::Error;
use crate::apply::Applier;
use crate::command::{CasTxn, Compare, Mutation, RangeQuery};
use crate::util::continue_key;

pub struct KvService {
    applier: Arc<Applier>,
    header: HeaderCtx,
}

impl KvService {
    pub(crate) fn new(applier: Arc<Applier>, header: HeaderCtx) -> Self {
        Self { applier, header }
    }

    fn header(&self, revision: i64) -> ResponseHeader {
        self.header.header(revision)
    }
}

pub(super) fn to_query(req: &RangeRequest) -> Result<RangeQuery, Error> {
    if req.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    if req.serializable {
        return Err(Error::Invalid("serializable reads are not supported"));
    }
    if req.limit < 0 {
        return Err(Error::Invalid("limit must not be negative"));
    }
    if req.revision < 0 {
        return Err(Error::Invalid("revision must not be negative"));
    }
    if req.sort_order != SortOrder::None as i32
        && !(req.sort_order == SortOrder::Ascend as i32
            && req.sort_target == SortTarget::Key as i32)
    {
        return Err(Error::Unsupported("only ascending key order is supported"));
    }
    if req.sort_target != SortTarget::Key as i32 {
        return Err(Error::Unsupported("only key sort target is supported"));
    }
    if has_revision_filters(req) {
        return Err(Error::Unsupported("revision filters are not supported"));
    }
    let sentinel = Bytes::from_static(b"\x00");
    let unbounded = req.range_end == sentinel;
    let key = req.key.clone();
    let start = if unbounded && key == sentinel {
        Bytes::new()
    } else {
        key.clone()
    };
    let end = if unbounded {
        None
    } else if req.range_end.is_empty() {
        Some(continue_key(&key))
    } else {
        Some(req.range_end.clone())
    };
    Ok(RangeQuery {
        start,
        end,
        revision: req.revision,
        limit: req.limit,
        keys_only: req.keys_only,
        count_only: req.count_only,
    })
}

pub(super) fn to_cas(req: &TxnRequest) -> Result<CasTxn, Error> {
    if req.compare.len() != 1 {
        return Err(Error::Unsupported("txn requires exactly one compare"));
    }
    let cmp: &ProtoCompare = &req.compare[0];
    if cmp.result != CompareResult::Equal as i32 {
        return Err(Error::Unsupported("only EQUAL compare is supported"));
    }
    if !cmp.range_end.is_empty() {
        return Err(Error::Unsupported("range compare is not supported"));
    }
    if cmp.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    let compare = match (CompareTarget::try_from(cmp.target), &cmp.target_union) {
        (Ok(CompareTarget::Mod), Some(TargetUnion::ModRevision(rev))) => Compare::Mod(*rev),
        (Ok(CompareTarget::Version), Some(TargetUnion::Version(ver))) => Compare::Version(*ver),
        _ => {
            return Err(Error::Unsupported(
                "only MOD and VERSION compare targets are supported",
            ));
        }
    };
    if req.success.len() != 1 {
        return Err(Error::Unsupported("txn requires exactly one success op"));
    }
    let then = match req.success[0].request.as_ref() {
        Some(OpRequest::RequestPut(put)) => {
            check_put(put)?;
            if put.key != cmp.key {
                return Err(Error::Unsupported("success op key must match compare key"));
            }
            Mutation::Put {
                value: put.value.clone(),
                lease: put.lease,
            }
        }
        Some(OpRequest::RequestDeleteRange(del)) => {
            check_delete(del)?;
            if del.key != cmp.key {
                return Err(Error::Unsupported("success op key must match compare key"));
            }
            Mutation::Delete
        }
        _ => {
            return Err(Error::Unsupported(
                "success op must be a put or single-key delete",
            ));
        }
    };
    if req.failure.len() > 1 {
        return Err(Error::Unsupported(
            "failure branch supports at most one point get",
        ));
    }
    let mut get_on_failure = false;
    if let Some(op) = req.failure.first() {
        match op.request.as_ref() {
            Some(OpRequest::RequestRange(range)) => {
                if range.revision != 0 {
                    return Err(Error::Unsupported(
                        "else get at explicit revision is not supported",
                    ));
                }
                if range.serializable {
                    return Err(Error::Invalid("serializable reads are not supported"));
                }
                if range.sort_order != SortOrder::None as i32 {
                    return Err(Error::Unsupported("else get sorting is not supported"));
                }
                if range.keys_only || range.count_only {
                    return Err(Error::Unsupported(
                        "else get keys_only/count_only is not supported",
                    ));
                }
                if range.limit != 0 && range.limit != 1 {
                    return Err(Error::Unsupported("else get limit must be 0 or 1"));
                }
                if has_revision_filters(range) {
                    return Err(Error::Unsupported("revision filters are not supported"));
                }
                if range.key != cmp.key || !range.range_end.is_empty() {
                    return Err(Error::Unsupported(
                        "else get must be a point read of the compare key",
                    ));
                }
                get_on_failure = true;
            }
            _ => return Err(Error::Unsupported("failure op must be a single point get")),
        }
    }
    Ok(CasTxn {
        key: cmp.key.clone(),
        compare,
        then,
        get_on_failure,
    })
}

fn has_revision_filters(req: &RangeRequest) -> bool {
    req.min_mod_revision != 0
        || req.max_mod_revision != 0
        || req.min_create_revision != 0
        || req.max_create_revision != 0
}

fn check_put(put: &PutRequest) -> Result<(), Error> {
    if put.prev_kv || put.ignore_value || put.ignore_lease {
        return Err(Error::Unsupported("put options are not supported"));
    }
    if put.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    Ok(())
}

fn check_delete(del: &DeleteRangeRequest) -> Result<(), Error> {
    if !del.range_end.is_empty() {
        return Err(Error::Unsupported("range delete is not supported"));
    }
    if del.prev_kv {
        return Err(Error::Unsupported("delete prev_kv is not supported"));
    }
    if del.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    Ok(())
}

#[async_trait]
impl Kv for KvService {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        let inner = request.into_inner();
        let query = to_query(&inner).map_err(into_status)?;
        let result = self.applier.range(query).await.map_err(into_status)?;
        let header = self.header(result.revision);
        Ok(Response::new(RangeResponse {
            header: Some(header),
            kvs: result.kvs.into_iter().map(into_proto_kv).collect(),
            more: result.more,
            count: result.count,
        }))
    }

    async fn put(&self, _request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        Err(to_status(&Error::Unsupported(
            "KV.Put is not supported, use KV.Txn",
        )))
    }

    async fn delete_range(
        &self,
        _request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        Err(to_status(&Error::Unsupported(
            "KV.DeleteRange is not supported, use KV.Txn",
        )))
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let inner = request.into_inner();
        let cas = to_cas(&inner).map_err(into_status)?;
        let get_on_failure = cas.get_on_failure;
        let is_put = matches!(cas.then, Mutation::Put { .. });
        let outcome = self.applier.txn(cas).await.map_err(into_status)?;
        let header = self.header(outcome.revision);
        let responses = if outcome.succeeded {
            if is_put {
                vec![ResponseOp {
                    response: Some(OpResponse::ResponsePut(PutResponse {
                        header: Some(header),
                        prev_kv: None,
                    })),
                }]
            } else {
                vec![ResponseOp {
                    response: Some(OpResponse::ResponseDeleteRange(DeleteRangeResponse {
                        header: Some(header),
                        deleted: outcome.deleted,
                        prev_kvs: vec![],
                    })),
                }]
            }
        } else if get_on_failure {
            let kvs = outcome
                .kv
                .map(|kv| vec![into_proto_kv(kv)])
                .unwrap_or_default();
            let count = kvs.len() as i64;
            vec![ResponseOp {
                response: Some(OpResponse::ResponseRange(RangeResponse {
                    header: Some(header),
                    kvs,
                    more: false,
                    count,
                })),
            }]
        } else {
            vec![]
        };
        Ok(Response::new(TxnResponse {
            header: Some(header),
            succeeded: outcome.succeeded,
            responses,
        }))
    }

    async fn compact(
        &self,
        request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        let req = request.into_inner();
        let revision = self
            .applier
            .compact(req.revision, req.physical)
            .await
            .map_err(into_status)?;
        Ok(Response::new(CompactionResponse {
            header: Some(self.header(revision)),
        }))
    }
}
