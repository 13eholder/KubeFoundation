use std::sync::Arc;

use kubefoundation_proto::Message;
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::kv_server::Kv;
use kubefoundation_proto::etcdserverpb::range_request::{SortOrder, SortTarget};
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::response_op::Response as OpResponse;
use kubefoundation_proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, Compare as ProtoCompare, DeleteRangeRequest,
    DeleteRangeResponse, PutRequest, PutResponse, RangeRequest, RangeResponse, ResponseOp,
    TxnRequest, TxnResponse,
};
use tokio::time::Instant;
use tonic::{Request, Response, Status};

use super::{
    HeaderCtx, check_bound_len, check_key_len, encoded_key_len, into_proto_kv, into_status,
};
use crate::Error;
use crate::command::{CasTxn, Compare, KeySpan, Mutation, RangeQuery};
use crate::compactor::Compactor;
use crate::layout::CHUNK_SIZE;
use crate::metrics::{record_grpc_request, record_txn_cas};
use crate::mvcc::Mvcc;

const FDB_SAFE_TX_BYTES: usize = 9_000_000;

pub struct KvService {
    mvcc: Arc<Mvcc>,
    compactor: Arc<Compactor>,
    header: HeaderCtx,
    max_request_bytes: usize,
}

impl KvService {
    pub(crate) fn new(
        mvcc: Arc<Mvcc>,
        compactor: Arc<Compactor>,
        header: HeaderCtx,
        max_request_bytes: usize,
    ) -> Self {
        Self {
            mvcc,
            compactor,
            header,
            max_request_bytes,
        }
    }
}

fn check_read_options(req: &RangeRequest, allow_sort_ascend: bool) -> Result<(), Error> {
    if req.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    check_bound_len(&req.key)?;
    check_bound_len(&req.range_end)?;
    if req.serializable {
        return Err(Error::Invalid("serializable reads are not supported"));
    }
    if req.limit < 0 {
        return Err(Error::Invalid("limit must not be negative"));
    }
    if req.revision < 0 {
        return Err(Error::Invalid("revision must not be negative"));
    }
    let valid_sort = req.sort_order == SortOrder::None as i32
        || (allow_sort_ascend && req.sort_order == SortOrder::Ascend as i32);
    if !valid_sort {
        return Err(Error::Unsupported("only ascending key order is supported"));
    }
    if req.sort_target != SortTarget::Key as i32 {
        return Err(Error::Unsupported("only key sort target is supported"));
    }
    if has_revision_filters(req) {
        return Err(Error::Unsupported("revision filters are not supported"));
    }
    Ok(())
}

pub(super) fn to_query(req: &RangeRequest) -> Result<RangeQuery, Error> {
    check_read_options(req, true)?;
    if req.range_end.is_empty() {
        if req.count_only || req.keys_only {
            return Err(Error::Unsupported(
                "point range does not support count_only or keys_only",
            ));
        }
        if req.limit > 1 {
            return Err(Error::Unsupported("point range limit must be 0 or 1"));
        }
        return Ok(RangeQuery::Point {
            key: req.key.clone(),
            revision: req.revision,
        });
    }
    let span = KeySpan::from_bounds(req.key.clone(), req.range_end.clone());
    if req.count_only {
        if req.keys_only {
            return Err(Error::Unsupported("count_only does not support keys_only"));
        }
        if req.limit != 0 {
            return Err(Error::Unsupported("count_only does not support limit"));
        }
        return Ok(RangeQuery::Count {
            span,
            revision: req.revision,
        });
    }
    if req.limit == 0 {
        Ok(RangeQuery::List {
            span,
            revision: req.revision,
            keys_only: req.keys_only,
        })
    } else {
        Ok(RangeQuery::Page {
            span,
            revision: req.revision,
            limit: req.limit,
            keys_only: req.keys_only,
        })
    }
}

fn exceeds_fdb_put_budget(key: &[u8], value_len: usize) -> bool {
    let ekey = encoded_key_len(key).saturating_add(64);
    let chunks = value_len.div_ceil(CHUNK_SIZE).max(1);
    let per_chunk = ekey.saturating_mul(3).saturating_add(128);
    let fixed = ekey.saturating_mul(12).saturating_add(4096);
    chunks
        .saturating_mul(per_chunk)
        .saturating_add(value_len)
        .saturating_add(fixed)
        > FDB_SAFE_TX_BYTES
}

pub(super) fn to_cas(req: &TxnRequest, max_request_bytes: usize) -> Result<CasTxn, Error> {
    if req.encoded_len() > max_request_bytes {
        return Err(Error::RequestTooLarge);
    }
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
    check_key_len(&cmp.key)?;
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
            check_put(put, max_request_bytes)?;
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
                check_else_get(range, &cmp.key)?;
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

fn check_else_get(range: &RangeRequest, expected_key: &[u8]) -> Result<(), Error> {
    check_read_options(range, false)?;
    if range.key != expected_key || !range.range_end.is_empty() {
        return Err(Error::Unsupported(
            "else get must be a point read of the compare key",
        ));
    }
    if range.revision != 0 || range.limit > 1 || range.keys_only || range.count_only {
        return Err(Error::Unsupported(
            "else get only supports current full point read",
        ));
    }
    Ok(())
}

fn has_revision_filters(req: &RangeRequest) -> bool {
    req.min_mod_revision != 0
        || req.max_mod_revision != 0
        || req.min_create_revision != 0
        || req.max_create_revision != 0
}

fn check_put(put: &PutRequest, max_request_bytes: usize) -> Result<(), Error> {
    if put.prev_kv || put.ignore_value || put.ignore_lease {
        return Err(Error::Unsupported("put options are not supported"));
    }
    if put.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    check_key_len(&put.key)?;
    if put.value.len() > max_request_bytes || exceeds_fdb_put_budget(&put.key, put.value.len()) {
        return Err(Error::RequestTooLarge);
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
    check_key_len(&del.key)?;
    Ok(())
}

#[tonic::async_trait]
impl Kv for KvService {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        let started = Instant::now();
        let res = self.range_inner(request.into_inner()).await;
        let code = match &res {
            Ok(_) => "ok",
            Err(status) => status.code().description(),
        };
        record_grpc_request("range", code, started.elapsed());
        res.map(Response::new)
    }

    async fn put(&self, _request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "KV.Put is not supported, use KV.Txn",
        )))
    }

    async fn delete_range(
        &self,
        _request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        Err(into_status(Error::Unsupported(
            "KV.DeleteRange is not supported, use KV.Txn",
        )))
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let started = Instant::now();
        let res = self.txn_inner(request.into_inner()).await;
        let code = match &res {
            Ok(_) => "ok",
            Err(status) => status.code().description(),
        };
        record_grpc_request("txn", code, started.elapsed());
        res.map(Response::new)
    }

    async fn compact(
        &self,
        request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        let started = Instant::now();
        let req = request.into_inner();
        let res = self
            .compactor
            .compact(req.revision, req.physical)
            .await
            .map(|revision| CompactionResponse {
                header: Some(self.header.header(revision)),
            })
            .map_err(into_status);
        let code = match &res {
            Ok(_) => "ok",
            Err(status) => status.code().description(),
        };
        record_grpc_request("compact", code, started.elapsed());
        res.map(Response::new)
    }
}

impl KvService {
    async fn range_inner(&self, inner: RangeRequest) -> Result<RangeResponse, Status> {
        let query = to_query(&inner).map_err(into_status)?;
        let result = self.mvcc.range(query).await.map_err(into_status)?;
        let header = self.header.header(result.revision);
        Ok(RangeResponse {
            header: Some(header),
            kvs: result.kvs.into_iter().map(into_proto_kv).collect(),
            more: result.more,
            count: result.count,
        })
    }

    async fn txn_inner(&self, inner: TxnRequest) -> Result<TxnResponse, Status> {
        let cas = to_cas(&inner, self.max_request_bytes).map_err(into_status)?;
        let get_on_failure = cas.get_on_failure;
        let is_put = matches!(cas.then, Mutation::Put { .. });
        let outcome = self.mvcc.cas_txn(cas).await.map_err(into_status)?;
        record_txn_cas(is_put, outcome.succeeded);
        let header = self.header.header(outcome.revision);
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
        Ok(TxnResponse {
            header: Some(header),
            succeeded: outcome.succeeded,
            responses,
        })
    }
}
