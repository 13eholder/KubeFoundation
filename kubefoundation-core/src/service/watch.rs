// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_stream::try_stream;
use futures::stream::BoxStream;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::Watch;
use kubefoundation_proto::etcdserverpb::{WatchCreateRequest, WatchRequest, WatchResponse};
use kubefoundation_proto::mvccpb;
use tonic::{Request, Response, Status, Streaming};

use super::{HeaderCtx, into_proto_kv, into_status};
use crate::Error;
use crate::command::{Event, EventType, KeySpan, WatchCreate, WatchFilter};
use crate::mvcc::check_bound_len;
use crate::util::wait_flag;
use crate::watcher::{SessionError, StreamCmd, StreamMsg, Watcher};

/// tonic gRPC implementation of `etcdserverpb.Watch`.
///
/// Supports create, cancel, and manual/periodic progress streams; rejects custom `watch_id`,
/// `fragment`, and `filters`, and returns `Unavailable("etcdserver: no leader")` while draining.
pub struct WatchService {
    watcher: Arc<Watcher>,
    header: HeaderCtx,
}

impl WatchService {
    pub(crate) fn new(watcher: Arc<Watcher>, header: HeaderCtx) -> Self {
        Self { watcher, header }
    }
}

#[tonic::async_trait]
impl Watch for WatchService {
    type WatchStream = BoxStream<'static, Result<WatchResponse, Status>>;

    async fn watch(
        &self,
        request: Request<Streaming<WatchRequest>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        if self.watcher.is_draining() {
            return Err(stopped());
        }

        let watcher = Arc::clone(&self.watcher);
        let header = self.header;
        let watch_req_stream = request.into_inner();

        let output_stream = try_stream! {
            let mut drain = watcher.subscribe_drain();
            if *drain.borrow() {
                Err(stopped())?;
            }
            let inbound = Box::pin(futures::stream::try_unfold(
                watch_req_stream,
                |mut watch_req_stream| async move {
                    let Some(request) = watch_req_stream.message().await? else {
                        return Ok(None);
                    };
                    let cmd = match request.request_union {
                        Some(RequestUnion::CreateRequest(request)) => {
                            StreamCmd::Create(to_watch(request).map_err(into_status)?)
                        }
                        Some(RequestUnion::CancelRequest(request)) => {
                            StreamCmd::Cancel(request.watch_id)
                        }
                        Some(RequestUnion::ProgressRequest(_)) => StreamCmd::Progress,
                        None => {
                            return Err(into_status(Error::Invalid("watch request is empty")));
                        }
                    };
                    Ok(Some((cmd, watch_req_stream)))
                },
            ));

            let mut events = watcher.stream_with(inbound);
            loop {
                let msg = tokio::select! {
                    biased;
                    _ = wait_flag(&mut drain) => Err(stopped()),
                    msg = events.recv() => msg.map_err(map_session_error),
                }?;
                match msg {
                    Some(msg) => yield response(header, msg),
                    None if *drain.borrow() => Err(stopped())?,
                    None => break,
                }
            }
        };
        Ok(Response::new(Box::pin(output_stream)))
    }
}

fn map_session_error(error: SessionError<Status>) -> Status {
    match error {
        SessionError::Core(err) => into_status(err),
        SessionError::Inbound(status) => status,
    }
}

fn stopped() -> Status {
    Status::unavailable("etcdserver: no leader")
}

pub(super) fn to_watch(request: WatchCreateRequest) -> Result<WatchCreate, Error> {
    if request.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    check_bound_len(&request.key)?;
    check_bound_len(&request.range_end)?;
    if request.start_revision < 0 {
        return Err(Error::Invalid("start revision must not be negative"));
    }
    if request.watch_id != 0 || request.fragment || !request.filters.is_empty() {
        return Err(Error::Unsupported(
            "custom watch IDs, filters and fragmentation are not supported",
        ));
    }
    Ok(WatchCreate {
        filter: WatchFilter {
            keys: KeySpan::from_bounds(request.key, request.range_end),
            prev_kv: request.prev_kv,
        },
        start_revision: request.start_revision,
        progress_notify: request.progress_notify,
    })
}

fn into_proto_event(event: Event) -> mvccpb::Event {
    let kind = match event.kind {
        EventType::Put => mvccpb::event::EventType::Put,
        EventType::Delete => mvccpb::event::EventType::Delete,
    };
    mvccpb::Event {
        r#type: kind as i32,
        kv: Some(into_proto_kv(event.kv)),
        prev_kv: event.prev_kv.map(into_proto_kv),
    }
}

fn response(header: HeaderCtx, msg: StreamMsg) -> WatchResponse {
    match msg {
        StreamMsg::Created { watch_id, revision } => WatchResponse {
            header: Some(header.header(revision)),
            watch_id,
            created: true,
            ..Default::default()
        },
        StreamMsg::Event {
            watch_id,
            revision,
            events,
        } => WatchResponse {
            header: Some(header.header(revision)),
            watch_id,
            events: events.into_iter().map(into_proto_event).collect(),
            ..Default::default()
        },
        StreamMsg::Progress { watch_id, revision } => WatchResponse {
            header: Some(header.header(revision)),
            watch_id,
            ..Default::default()
        },
        StreamMsg::Canceled {
            watch_id,
            revision,
            compact_revision,
        } => WatchResponse {
            header: Some(header.header(revision)),
            watch_id,
            canceled: true,
            compact_revision,
            ..Default::default()
        },
    }
}
