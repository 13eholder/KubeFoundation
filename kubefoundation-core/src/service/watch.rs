use std::collections::HashMap;
use std::sync::Arc;

use async_stream::try_stream;
use futures::stream::BoxStream;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::Watch;
use kubefoundation_proto::etcdserverpb::{WatchRequest, WatchResponse};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};
use tonic::{Request, Response, Status, Streaming};

use crate::watcher::{PROGRESS_INTERVAL, WatchEvent, Watcher};
use crate::{Error, WatchCreateRequest};

use super::header;

const OUTPUT_QUEUE: usize = 64;
const EVENT_QUEUE: usize = 64;

pub struct WatchService {
    watcher: Arc<Watcher>,
}

impl WatchService {
    pub(crate) fn new(watcher: Arc<Watcher>) -> Self {
        Self { watcher }
    }
}

struct WatchHandle {
    /// create watcher时指定的revision
    start_revision: i64,
    delivered: i64,
    progress_notify: bool,
    task: AbortHandle,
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

fn response(watcher: &Watcher, revision: i64) -> WatchResponse {
    WatchResponse {
        header: Some(header(watcher.cluster_id(), watcher.member_id(), revision)),
        ..Default::default()
    }
}

async fn run_stream(
    watcher: Arc<Watcher>,
    mut watch_req_stream: Streaming<WatchRequest>,
    watch_resp_tx: mpsc::Sender<Result<WatchResponse, Error>>,
    require_leader: bool,
) -> Result<(), Status> {
    let mut watch_handles: HashMap<i64, WatchHandle> = HashMap::new();
    let mut next_watch_id = 0i64;
    let mut tasks = JoinSet::new();
    let (event_tx, mut event_rx) = mpsc::channel::<WatchEvent>(EVENT_QUEUE);
    let mut stop = watcher.stop.clone();
    let mut pending_progress = None;
    let mut ticks = tokio::time::interval(PROGRESS_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticks.tick().await;

    loop {
        if *stop.borrow() {
            return Err(stopped(require_leader));
        }

        tokio::select! {
            _ = stop.changed() => return Err(stopped(require_leader)),
            // control stream
            request = watch_req_stream.message() => {
                let Some(request) = request? else { return Ok(()) };
                match request.request_union {
                    Some(RequestUnion::CreateRequest(request)) => {
                        if let Err(error) = validate(&request) {
                            let _ = watch_resp_tx.send(Err(error)).await;
                            return Ok(());
                        }
                        let (current_revision, compact_revision) = watcher.head().await?;
                        let start_revision = if request.start_revision == 0 {
                            current_revision + 1
                        } else {
                            request.start_revision
                        };
                        let watch_id = next_watch_id;
                        next_watch_id += 1;

                        let mut resp = response(&watcher, current_revision);
                        resp.watch_id = watch_id;
                        resp.created = true;
                        if watch_resp_tx.send(Ok(resp)).await.is_err() {
                            return Ok(());
                        }

                        if start_revision < compact_revision {
                            let mut canceled = response(&watcher, current_revision);
                            canceled.watch_id = watch_id;
                            canceled.canceled = true;
                            canceled.compact_revision = compact_revision;
                            if watch_resp_tx.send(Ok(canceled)).await.is_err() {
                                return Ok(());
                            }
                            continue;
                        }

                        let subscription = watcher.subscribe();
                        let delivered = start_revision.min(subscription.0 + 1) - 1;
                        let progress_notify = request.progress_notify;
                        let task = tasks.spawn({
                            let watcher = Arc::clone(&watcher);
                            let output = event_tx.clone();
                            async move {
                                watcher
                                    .pump(watch_id, request, start_revision, subscription, output)
                                    .await
                            }
                        });
                        watch_handles.insert(watch_id, WatchHandle {
                            start_revision,
                            delivered,
                            progress_notify,
                            task,
                        });
                    },
                    Some(RequestUnion::CancelRequest(request)) => {
                        let mut canceled = response(&watcher, watcher.published());
                        canceled.watch_id = request.watch_id;
                        canceled.canceled = true;
                        if let Some(active) = watch_handles.remove(&request.watch_id) {
                            active.task.abort();
                        }
                        if watch_resp_tx.send(Ok(canceled)).await.is_err() {
                            return Ok(());
                        }
                    },
                    Some(RequestUnion::ProgressRequest(_)) => {
                        pending_progress = Some(watcher.progress().await?);
                    },
                    None => return Err(Status::invalid_argument("watch request is empty")),
                }
            },
            Some(delivery) = event_rx.recv() => {
                if let Some(current) = watch_handles.get_mut(&delivery.id) {
                    if delivery.compact_revision != 0 {
                        let mut canceled = response(&watcher, delivery.revision);
                        canceled.watch_id = delivery.id;
                        canceled.canceled = true;
                        canceled.compact_revision = delivery.compact_revision;
                        if watch_resp_tx.send(Ok(canceled)).await.is_err() {
                            return Ok(());
                        }
                        if let Some(active) = watch_handles.remove(&delivery.id) {
                            active.task.abort();
                        }
                    } else {
                        current.delivered = current.delivered.max(delivery.revision);
                        if !delivery.events.is_empty() {
                            let mut reply = response(&watcher, delivery.revision);
                            reply.watch_id = delivery.id;
                            reply.events = delivery.events;
                            if watch_resp_tx.send(Ok(reply)).await.is_err() {
                                return Ok(());
                            }
                        }
                    }
                }
            },
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                match result {
                    Ok(Ok(())) => {},
                    Ok(Err(error)) => return Err(error),
                    Err(error) if error.is_cancelled() => {},
                    Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    Err(error) => return Err(Status::internal(format!("watch task failed: {error}"))),
                }
            },
            _ = ticks.tick() => {
                let published = watcher.published();
                for (&watch_id, current) in &watch_handles {
                    if current.progress_notify
                        && current.delivered >= published
                        && current.delivered + 1 >= current.start_revision
                    {
                        let mut reply = response(&watcher, current.delivered);
                        reply.watch_id = watch_id;
                        if watch_resp_tx.send(Ok(reply)).await.is_err() {
                            return Ok(());
                        }
                    }
                }
            },
        }
        if let Some(target) = pending_progress
            && watch_handles
                .values()
                .all(|watch| watch.delivered >= target)
        {
            let mut reply = response(&watcher, target);
            reply.watch_id = -1;
            if watch_resp_tx.send(Ok(reply)).await.is_err() {
                return Ok(());
            }
            pending_progress = None;
        }
    }
}
