use std::sync::Arc;

use async_stream::try_stream;
use futures::stream::BoxStream;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::Watch;
use kubefoundation_proto::etcdserverpb::{WatchRequest, WatchResponse};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status, Streaming};

use super::header;
use crate::Error;
use crate::command::WatchCreateRequest;
use crate::watcher::{EVENT_QUEUE, StreamMsg, Watcher};

const OUTPUT_QUEUE: usize = 1024;

pub struct WatchService {
    watcher: Arc<Watcher>,
}

impl WatchService {
    pub(crate) fn new(watcher: Arc<Watcher>) -> Self {
        Self { watcher }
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

        if *self.watcher.stop.borrow() {
            return Err(stopped(require_leader));
        }

        let (sender, mut receiver) = mpsc::channel(OUTPUT_QUEUE);
        let watcher = Arc::clone(&self.watcher);

        let output_stream = try_stream! {
            let run = run_stream(watcher, request.into_inner(), sender, require_leader);
            tokio::pin!(run);
            let mut running = true;
            loop {
                let response = tokio::select! {
                    biased;
                    result = &mut run, if running => {
                        running = false;
                        result.map(|()| None)
                    },
                    Some(response) = receiver.recv() => response.map(Some).map_err(Status::from),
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

fn validate(request: &WatchCreateRequest) -> Result<(), Error> {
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
    Ok(())
}

fn response(watcher: &Watcher, msg: StreamMsg) -> WatchResponse {
    match msg {
        StreamMsg::Created { id, revision } => WatchResponse {
            header: Some(header(
                watcher.cluster_id(),
                watcher.member_id(),
                revision,
                watcher.epoch(),
            )),
            watch_id: id,
            created: true,
            ..Default::default()
        },
        StreamMsg::Event {
            id,
            revision,
            events,
        } => WatchResponse {
            header: Some(header(
                watcher.cluster_id(),
                watcher.member_id(),
                revision,
                watcher.epoch(),
            )),
            watch_id: id,
            events,
            ..Default::default()
        },
        StreamMsg::Progress { id, revision } => WatchResponse {
            header: Some(header(
                watcher.cluster_id(),
                watcher.member_id(),
                revision,
                watcher.epoch(),
            )),
            watch_id: id,
            ..Default::default()
        },
        StreamMsg::Canceled {
            id,
            revision,
            compact_revision,
        } => WatchResponse {
            header: Some(header(
                watcher.cluster_id(),
                watcher.member_id(),
                revision,
                watcher.epoch(),
            )),
            watch_id: id,
            canceled: true,
            compact_revision,
            ..Default::default()
        },
    }
}

async fn run_stream(
    watcher: Arc<Watcher>,
    mut watch_req_stream: Streaming<WatchRequest>,
    watch_resp_tx: mpsc::Sender<Result<WatchResponse, Error>>,
    require_leader: bool,
) -> Result<(), Status> {
    let mut session = watcher.session(EVENT_QUEUE);
    let mut stop = watcher.stop.clone();
    loop {
        if *stop.borrow() {
            return Err(stopped(require_leader));
        }
        tokio::select! {
            _ = stop.changed() => return Err(stopped(require_leader)),
            request = watch_req_stream.message() => {
                let Some(request) = request? else {
                    while let Some(msg) = session.try_recv() {
                        if watch_resp_tx.send(Ok(response(&watcher, msg))).await.is_err() {
                            return Ok(());
                        }
                    }
                    return Ok(());
                };
                match request.request_union {
                    Some(RequestUnion::CreateRequest(request)) => {
                        if let Err(error) = validate(&request) {
                            let _ = watch_resp_tx.send(Err(error)).await;
                            return Ok(());
                        }
                        session.create(request).await?;
                    },
                    Some(RequestUnion::CancelRequest(request)) => {
                        session.cancel(request.watch_id).await?;
                    },
                    Some(RequestUnion::ProgressRequest(_)) => {
                        session.progress().await?;
                    },
                    None => return Err(Status::invalid_argument("watch request is empty")),
                }
            },
            msg = session.recv() => {
                let msg = msg?;
                if watch_resp_tx.send(Ok(response(&watcher, msg))).await.is_err() {
                    return Ok(());
                }
            },
        }
    }
}
