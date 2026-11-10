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
use prost::Message;
use tonic::codegen::async_trait;
use tonic::{Request, Response, Status};

use crate::command::{CasTxn, Compare, Mutation, RangeQuery};
use crate::error::Error;
use crate::layout::continue_key;
use crate::store::{MAX_TXN_REQUEST_BYTES, Store};
use crate::value::MAX_VALUE_BYTES;

const RAFT_TERM: u64 = 1;
const GRPC_DECODE_LIMIT: usize = 2 * 1024 * 1024;

pub struct KvService {
    store: Arc<Store>,
}

impl KvService {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    fn header(&self, revision: i64) -> ResponseHeader {
        ResponseHeader {
            cluster_id: self.store.cluster_id(),
            member_id: self.store.member_id(),
            revision,
            raft_term: RAFT_TERM,
        }
    }
}

fn invalid(reason: &'static str) -> Error {
    Error::Invalid(reason)
}

fn unsupported(reason: &'static str) -> Error {
    Error::Unsupported(reason)
}

pub fn to_query(req: &RangeRequest) -> Result<RangeQuery, Error> {
    if req.key.is_empty() {
        return Err(invalid("key is not provided"));
    }
    if req.serializable {
        return Err(invalid("serializable reads are not supported"));
    }
    if req.limit < 0 {
        return Err(invalid("limit must not be negative"));
    }
    if req.revision < 0 {
        return Err(invalid("revision must not be negative"));
    }
    if req.sort_order != SortOrder::None as i32
        && !(req.sort_order == SortOrder::Ascend as i32
            && req.sort_target == SortTarget::Key as i32)
    {
        return Err(unsupported("only ascending key order is supported"));
    }
    if req.sort_target != SortTarget::Key as i32 {
        return Err(unsupported("only key sort target is supported"));
    }
    if req.min_mod_revision != 0
        || req.max_mod_revision != 0
        || req.min_create_revision != 0
        || req.max_create_revision != 0
    {
        return Err(unsupported("revision filters are not supported"));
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

pub fn to_cas(req: &TxnRequest) -> Result<(CasTxn, bool), Error> {
    if req.encoded_len() > MAX_TXN_REQUEST_BYTES {
        return Err(Error::RequestTooLarge);
    }
    if req.compare.len() != 1 {
        return Err(unsupported("txn requires exactly one compare"));
    }
    let c: &ProtoCompare = &req.compare[0];
    if c.result != CompareResult::Equal as i32 {
        return Err(unsupported("only EQUAL compare is supported"));
    }
    if !c.range_end.is_empty() {
        return Err(unsupported("range compare is not supported"));
    }
    if c.key.is_empty() {
        return Err(invalid("key is not provided"));
    }
    let compare = match (CompareTarget::try_from(c.target), &c.target_union) {
        (Ok(CompareTarget::Mod), Some(TargetUnion::ModRevision(v))) => Compare::Mod(*v),
        (Ok(CompareTarget::Version), Some(TargetUnion::Version(v))) => Compare::Version(*v),
        _ => {
            return Err(unsupported(
                "only MOD and VERSION compare targets are supported",
            ));
        }
    };
    if req.success.len() != 1 {
        return Err(unsupported("txn requires exactly one success op"));
    }
    let then = match req.success[0].request.as_ref() {
        Some(OpRequest::RequestPut(p)) => {
            check_put(p)?;
            if p.key != c.key {
                return Err(unsupported("success op key must match compare key"));
            }
            Mutation::Put {
                value: p.value.clone(),
            }
        }
        Some(OpRequest::RequestDeleteRange(d)) => {
            check_delete(d)?;
            if d.key != c.key {
                return Err(unsupported("success op key must match compare key"));
            }
            Mutation::Delete
        }
        _ => return Err(unsupported("success op must be a put or single-key delete")),
    };
    if req.failure.len() > 1 {
        return Err(unsupported("failure branch supports at most one point get"));
    }
    let mut get_on_failure = false;
    if let Some(op) = req.failure.first() {
        match op.request.as_ref() {
            Some(OpRequest::RequestRange(r)) => {
                if r.revision != 0 {
                    return Err(unsupported(
                        "else get at explicit revision is not supported",
                    ));
                }
                if r.serializable {
                    return Err(invalid("serializable reads are not supported"));
                }
                if r.sort_order != SortOrder::None as i32 {
                    return Err(unsupported("else get sorting is not supported"));
                }
                if r.keys_only || r.count_only {
                    return Err(unsupported(
                        "else get keys_only/count_only is not supported",
                    ));
                }
                if r.limit != 0 && r.limit != 1 {
                    return Err(unsupported("else get limit must be 0 or 1"));
                }
                if r.min_mod_revision != 0
                    || r.max_mod_revision != 0
                    || r.min_create_revision != 0
                    || r.max_create_revision != 0
                {
                    return Err(unsupported("revision filters are not supported"));
                }
                if r.key != c.key || !r.range_end.is_empty() {
                    return Err(unsupported(
                        "else get must be a point read of the compare key",
                    ));
                }
                get_on_failure = true;
            }
            _ => return Err(unsupported("failure op must be a single point get")),
        }
    }
    Ok((
        CasTxn {
            key: c.key.clone(),
            compare,
            then,
            get_on_failure,
        },
        get_on_failure,
    ))
}

fn check_put(p: &PutRequest) -> Result<(), Error> {
    if p.lease != 0 {
        return Err(invalid("lease is not supported"));
    }
    if p.prev_kv || p.ignore_value || p.ignore_lease {
        return Err(unsupported("put options are not supported"));
    }
    if p.key.is_empty() {
        return Err(invalid("key is not provided"));
    }
    if p.value.len() > MAX_VALUE_BYTES {
        return Err(Error::RequestTooLarge);
    }
    Ok(())
}

fn check_delete(d: &DeleteRangeRequest) -> Result<(), Error> {
    if !d.range_end.is_empty() {
        return Err(unsupported("range delete is not supported"));
    }
    if d.prev_kv {
        return Err(unsupported("delete prev_kv is not supported"));
    }
    if d.key.is_empty() {
        return Err(invalid("key is not provided"));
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
        let query = to_query(&inner).map_err(Status::from)?;
        let result = self.store.range(query).await.map_err(Status::from)?;
        let header = self.header(result.revision);
        Ok(Response::new(RangeResponse {
            header: Some(header),
            kvs: result.kvs,
            more: result.more,
            count: result.count,
        }))
    }

    async fn put(&self, _request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        Err(unsupported("KV.Put is not supported, use KV.Txn").to_status())
    }

    async fn delete_range(
        &self,
        _request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        Err(unsupported("KV.DeleteRange is not supported, use KV.Txn").to_status())
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let inner = request.into_inner();
        let (cas, get_on_failure) = to_cas(&inner).map_err(Status::from)?;
        let is_put = matches!(cas.then, Mutation::Put { .. });
        let outcome = self.store.cas_txn(cas).await.map_err(Status::from)?;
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
            let kvs = outcome.else_kv.map(|kv| vec![kv]).unwrap_or_default();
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
        if req.physical {
            return Err(unsupported("physical compaction is not supported").to_status());
        }
        let revision = self
            .store
            .compact(req.revision)
            .await
            .map_err(Status::from)?;
        Ok(Response::new(CompactionResponse {
            header: Some(self.header(revision)),
        }))
    }
}

pub fn decode_limit() -> usize {
    GRPC_DECODE_LIMIT
}
