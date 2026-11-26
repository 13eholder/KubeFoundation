use std::sync::Arc;

use async_stream::try_stream;
use futures::stream::BoxStream;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::Watch;
use kubefoundation_proto::etcdserverpb::{WatchCreateRequest, WatchRequest, WatchResponse};
use kubefoundation_proto::mvccpb;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status, Streaming};

use super::{HeaderCtx, into_proto_kv, into_status};
use crate::Error;
use crate::command::{Event, EventType, KeySpan, WatchCreate, WatchFilter};
use crate::util::wait_flag;
use crate::watcher::{SessionControl, StreamMsg, Watcher};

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

        let (sender, mut receiver) = mpsc::channel(self.watcher.output_queue());
        let watcher = Arc::clone(&self.watcher);
        let header = self.header;

        let output_stream = try_stream! {
            let run = run_stream(watcher, header, request.into_inner(), sender, require_leader);
            tokio::pin!(run);
            let mut running = true;
            loop {
                let response = tokio::select! {
                    biased;
                    result = &mut run, if running => {
                        running = false;
                        result.map(|()| None)
                    },
                    Some(response) = receiver.recv() => response.map(Some).map_err(into_status),
                    else => break,
                };
                if let Some(response) = response? {
                    yield response;
                }
            }
        };
        Ok(Response::new(Box::pin(output_stream)))
    }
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

enum InboundError {
    Protocol(Error),
    Status(Status),
}

async fn read_requests(
    control: SessionControl,
    mut watch_req_stream: Streaming<WatchRequest>,
) -> Result<(), InboundError> {
    loop {
        let Some(request) = watch_req_stream
            .message()
            .await
            .map_err(InboundError::Status)?
        else {
            return Ok(());
        };
        match request.request_union {
            Some(RequestUnion::CreateRequest(request)) => {
                let create = to_watch(request).map_err(InboundError::Protocol)?;
                if !control
                    .create(create)
                    .await
                    .map_err(|err| InboundError::Status(into_status(err)))?
                {
                    return Ok(());
                }
            }
            Some(RequestUnion::CancelRequest(request)) => {
                if !control.cancel(request.watch_id).await {
                    return Ok(());
                }
            }
            Some(RequestUnion::ProgressRequest(_)) => {
                if !control
                    .progress()
                    .await
                    .map_err(|err| InboundError::Status(into_status(err)))?
                {
                    return Ok(());
                }
            }
            None => {
                return Err(InboundError::Status(Status::invalid_argument(
                    "watch request is empty",
                )));
            }
        }
    }
}

async fn finish_inbound(
    result: Result<(), InboundError>,
    stop: &mut tokio::sync::watch::Receiver<bool>,
    watch_resp_tx: &mpsc::Sender<Result<WatchResponse, Error>>,
    require_leader: bool,
) -> Result<bool, Status> {
    match result {
        Ok(()) => Ok(true),
        Err(InboundError::Protocol(error)) => {
            tokio::select! {
                biased;
                _ = wait_flag(stop) => Err(stopped(require_leader)),
                _ = watch_resp_tx.send(Err(error)) => Ok(false),
            }
        }
        Err(InboundError::Status(status)) => Err(status),
    }
}

async fn run_stream(
    watcher: Arc<Watcher>,
    header: HeaderCtx,
    watch_req_stream: Streaming<WatchRequest>,
    watch_resp_tx: mpsc::Sender<Result<WatchResponse, Error>>,
    require_leader: bool,
) -> Result<(), Status> {
    let (control, mut events) = watcher.session(watcher.event_queue()).split();
    let mut stop = watcher.subscribe_stop();
    if *stop.borrow() {
        return Err(stopped(require_leader));
    }
    let inbound = read_requests(control, watch_req_stream);
    tokio::pin!(inbound);
    let mut reading = true;
    loop {
        let permit = tokio::select! {
            biased;
            _ = wait_flag(&mut stop) => return Err(stopped(require_leader)),
            result = &mut inbound, if reading => {
                reading = false;
                if finish_inbound(result, &mut stop, &watch_resp_tx, require_leader).await? {
                    continue;
                }
                return Ok(());
            }
            permit = watch_resp_tx.reserve() => match permit {
                Ok(permit) => permit,
                Err(_) => return Ok(()),
            },
        };
        tokio::select! {
            biased;
            _ = wait_flag(&mut stop) => return Err(stopped(require_leader)),
            result = &mut inbound, if reading => {
                drop(permit);
                reading = false;
                if !finish_inbound(result, &mut stop, &watch_resp_tx, require_leader).await? {
                    return Ok(());
                }
            }
            msg = events.recv() => match msg.map_err(into_status)? {
                Some(msg) => permit.send(Ok(response(header, msg))),
                None => {
                    if *stop.borrow() {
                        return Err(stopped(require_leader));
                    }
                    return Ok(());
                }
            },
        }
    }
}
