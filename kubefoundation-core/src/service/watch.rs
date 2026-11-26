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
use crate::util::wait_stop;
use crate::watcher::{StreamMsg, WatchStreamControl, Watcher};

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
        let require_leader = request
            .metadata()
            .get("hasleader")
            .is_some_and(|v| v == "true");

        if self.watcher.is_stopped() {
            return Err(stopped(require_leader));
        }

        let watcher = Arc::clone(&self.watcher);
        let header = self.header;
        let watch_req_stream = request.into_inner();

        let output_stream = try_stream! {
            let (control, mut events) = watcher.stream(watcher.event_queue()).split();
            let mut stop = watcher.subscribe_stop();
            if *stop.borrow() {
                Err(stopped(require_leader))?;
            }
            let inbound = read_requests(control, watch_req_stream);
            tokio::pin!(inbound);
            let mut reading = true;
            loop {
                let step = tokio::select! {
                    biased;
                    _ = wait_stop(&mut stop) => Err(stopped(require_leader)),
                    result = &mut inbound, if reading => {
                        reading = false;
                        result.map(|()| StreamStep::Continue)
                    }
                    msg = events.recv() => match msg.map_err(into_status) {
                        Ok(Some(msg)) => Ok(StreamStep::Yield(response(header, msg))),
                        Ok(None) if *stop.borrow() => Err(stopped(require_leader)),
                        Ok(None) => Ok(StreamStep::Done),
                        Err(status) => Err(status),
                    },
                };
                match step? {
                    StreamStep::Yield(resp) => yield resp,
                    StreamStep::Continue => {}
                    StreamStep::Done => break,
                }
            }
        };
        Ok(Response::new(Box::pin(output_stream)))
    }
}

enum StreamStep {
    Yield(WatchResponse),
    Continue,
    Done,
}

fn stopped(require_leader: bool) -> Status {
    if require_leader {
        Status::unavailable("etcdserver: no leader")
    } else {
        Status::unavailable("watch backend stopped")
    }
}

pub(super) fn to_watch(request: WatchCreateRequest) -> Result<WatchCreate, Error> {
    if request.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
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

async fn read_requests(
    control: WatchStreamControl,
    mut watch_req_stream: Streaming<WatchRequest>,
) -> Result<(), Status> {
    loop {
        let Some(request) = watch_req_stream.message().await? else {
            return Ok(());
        };
        match request.request_union {
            Some(RequestUnion::CreateRequest(request)) => {
                let create = to_watch(request).map_err(into_status)?;
                if !control.create(create).await.map_err(into_status)? {
                    return Ok(());
                }
            }
            Some(RequestUnion::CancelRequest(request)) => {
                if !control.cancel(request.watch_id).await {
                    return Ok(());
                }
            }
            Some(RequestUnion::ProgressRequest(_)) => {
                if !control.progress().await.map_err(into_status)? {
                    return Ok(());
                }
            }
            None => {
                return Err(Status::invalid_argument("watch request is empty"));
            }
        }
    }
}
