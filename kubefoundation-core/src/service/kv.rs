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
use crate::command::{CasTxn, Compare, Mutation, RangeQuery};
use crate::store::Store;
use crate::util::continue_key;

pub struct KvService {
    store: Arc<Store>,
    header: HeaderCtx,
}

impl KvService {
    pub(crate) fn new(store: Arc<Store>, header: HeaderCtx) -> Self {
        Self { store, header }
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
    if req.min_mod_revision != 0
        || req.max_mod_revision != 0
        || req.min_create_revision != 0
        || req.max_create_revision != 0
    {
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
    } else if req.range_end == key {
        Some(key)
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
    let c: &ProtoCompare = &req.compare[0];
    if c.result != CompareResult::Equal as i32 {
        return Err(Error::Unsupported("only EQUAL compare is supported"));
    }
    if !c.range_end.is_empty() {
        return Err(Error::Unsupported("range compare is not supported"));
    }
    if c.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    let compare = match (CompareTarget::try_from(c.target), &c.target_union) {
        (Ok(CompareTarget::Mod), Some(TargetUnion::ModRevision(v))) => Compare::Mod(*v),
        (Ok(CompareTarget::Version), Some(TargetUnion::Version(v))) => Compare::Version(*v),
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
        Some(OpRequest::RequestPut(p)) => {
            check_put(p)?;
            if p.key != c.key {
                return Err(Error::Unsupported("success op key must match compare key"));
            }
            Mutation::Put {
                value: p.value.clone(),
                lease: p.lease,
            }
        }
        Some(OpRequest::RequestDeleteRange(d)) => {
            check_delete(d)?;
            if d.key != c.key {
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
            Some(OpRequest::RequestRange(r)) => {
                if r.revision != 0 {
                    return Err(Error::Unsupported(
                        "else get at explicit revision is not supported",
                    ));
                }
                if r.serializable {
                    return Err(Error::Invalid("serializable reads are not supported"));
                }
                if r.sort_order != SortOrder::None as i32 {
                    return Err(Error::Unsupported("else get sorting is not supported"));
                }
                if r.keys_only || r.count_only {
                    return Err(Error::Unsupported(
                        "else get keys_only/count_only is not supported",
                    ));
                }
                if r.limit != 0 && r.limit != 1 {
                    return Err(Error::Unsupported("else get limit must be 0 or 1"));
                }
                if r.min_mod_revision != 0
                    || r.max_mod_revision != 0
                    || r.min_create_revision != 0
                    || r.max_create_revision != 0
                {
                    return Err(Error::Unsupported("revision filters are not supported"));
                }
                if r.key != c.key || !r.range_end.is_empty() {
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
        key: c.key.clone(),
        compare,
        then,
        get_on_failure,
    })
}

fn check_put(p: &PutRequest) -> Result<(), Error> {
    if p.prev_kv || p.ignore_value || p.ignore_lease {
        return Err(Error::Unsupported("put options are not supported"));
    }
    if p.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    Ok(())
}

fn check_delete(d: &DeleteRangeRequest) -> Result<(), Error> {
    if !d.range_end.is_empty() {
        return Err(Error::Unsupported("range delete is not supported"));
    }
    if d.prev_kv {
        return Err(Error::Unsupported("delete prev_kv is not supported"));
    }
    if d.key.is_empty() {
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
        let result = self.store.range(query).await.map_err(into_status)?;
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
        let outcome = self.store.cas_txn(cas).await.map_err(into_status)?;
        let header = self.header(outcome.revision);
        let inner_header = header;
        let responses = if outcome.succeeded {
            if is_put {
                vec![ResponseOp {
                    response: Some(OpResponse::ResponsePut(PutResponse {
                        header: Some(inner_header),
                        prev_kv: None,
                    })),
                }]
            } else {
                vec![ResponseOp {
                    response: Some(OpResponse::ResponseDeleteRange(DeleteRangeResponse {
                        header: Some(inner_header),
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
                    header: Some(inner_header),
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
            .store
            .compact(req.revision, req.physical)
            .await
            .map_err(into_status)?;
        Ok(Response::new(CompactionResponse {
            header: Some(self.header(revision)),
        }))
    }
}
