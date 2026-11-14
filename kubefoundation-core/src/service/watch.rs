use std::collections::HashMap;
use std::sync::Arc;

use futures::stream::BoxStream;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::Watch;
use kubefoundation_proto::etcdserverpb::{WatchRequest, WatchResponse};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle, JoinSet};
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

struct ActiveWatch {
    start: i64,
    delivered: i64,
    progress_notify: bool,
    task: AbortHandle,
}

struct StreamState {
    receiver: mpsc::Receiver<WatchResponse>,
    terminal_rx: oneshot::Receiver<Status>,
    task: JoinHandle<()>,
    finished: bool,
}

impl Drop for StreamState {
    fn drop(&mut self) {
        self.task.abort();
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

        let (sender, receiver) = mpsc::channel(OUTPUT_QUEUE);
        let (terminal_tx, terminal_rx) = oneshot::channel();

        let watcher = Arc::clone(&self.watcher);
        let task = tokio::spawn(async move {
            if let Err(error) =
                run_stream(watcher, request.into_inner(), sender, require_leader).await
            {
                let _ = terminal_tx.send(error);
            }
        });

        let state = StreamState {
            receiver,
            terminal_rx,
            task,
            finished: false,
        };

        let output = futures::stream::unfold(state, |mut state| async move {
            if state.finished {
                return None;
            }
            let response = tokio::select! {
                biased;
                terminal = &mut state.terminal_rx => {
                    state.finished = true;
                    match terminal {
                        Ok(error) => Err(error),
                        Err(_) => return None,
                    }
                },
                response = state.receiver.recv() => match response {
                    Some(response) => Ok(response),
                    None => return None,
                },
            };
            Some((response, state))
        });
        Ok(Response::new(Box::pin(output)))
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
    output: mpsc::Sender<WatchResponse>,
    require_leader: bool,
) -> Result<(), Status> {
    let mut active: HashMap<i64, ActiveWatch> = HashMap::new();
    let mut next_id = 0i64;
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
            request = watch_req_stream.message() => {
                let Some(request) = request? else { return Ok(()) };
                match request.request_union {
                    Some(RequestUnion::CreateRequest(request)) => {
                        if let Err(error) = validate(&request) {
                            let mut reply = response(&watcher, watcher.published());
                            reply.watch_id = request.watch_id;
                            reply.created = true;
                            reply.canceled = true;
                            reply.cancel_reason = error.to_string();
                            if output.send(reply).await.is_err() {
                                return Ok(());
                            }
                        } else {
                            let (current, compact) = watcher.head().await?;
                            let start = if request.start_revision == 0 {
                                current + 1
                            } else {
                                request.start_revision
                            };
                            let id = next_id;
                            next_id += 1;

                            let mut created = response(&watcher, current);
                            created.watch_id = id;
                            created.created = true;
                            if output.send(created).await.is_err() {
                                return Ok(());
                            }

                            if start < compact {
                                let mut canceled = response(&watcher, current);
                                canceled.watch_id = id;
                                canceled.canceled = true;
                                canceled.compact_revision = compact;
                                if output.send(canceled).await.is_err() {
                                    return Ok(());
                                }
                            } else {
                                let progress_notify = request.progress_notify;
                                let subscription = watcher.subscribe();
                                let delivered = start.min(subscription.0 + 1) - 1;
                                let task = tasks.spawn({
                                    let watcher = Arc::clone(&watcher);
                                    let output = event_tx.clone();
                                    async move {
                                        watcher
                                            .pump(id, request, start, subscription, output)
                                            .await
                                    }
                                });
                                active.insert(id, ActiveWatch {
                                    start,
                                    delivered,
                                    progress_notify,
                                    task,
                                });
                            }
                        }
                    },
                    Some(RequestUnion::CancelRequest(request)) => {
                        let mut canceled = response(&watcher, watcher.published());
                        canceled.watch_id = request.watch_id;
                        canceled.canceled = true;
                        if let Some(active) = active.remove(&request.watch_id) {
                            active.task.abort();
                        }
                        if output.send(canceled).await.is_err() {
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
                if let Some(current) = active.get_mut(&delivery.id) {
                    if delivery.compact_revision != 0 {
                        let mut canceled = response(&watcher, delivery.revision);
                        canceled.watch_id = delivery.id;
                        canceled.canceled = true;
                        canceled.compact_revision = delivery.compact_revision;
                        if output.send(canceled).await.is_err() {
                            return Ok(());
                        }
                        if let Some(active) = active.remove(&delivery.id) {
                            active.task.abort();
                        }
                    } else {
                        current.delivered = current.delivered.max(delivery.revision);
                        if !delivery.events.is_empty() {
                            let mut reply = response(&watcher, delivery.revision);
                            reply.watch_id = delivery.id;
                            reply.events = delivery.events;
                            if output.send(reply).await.is_err() {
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
                for (&id, current) in &active {
                    if current.progress_notify
                        && current.delivered >= published
                        && current.delivered + 1 >= current.start
                    {
                        let mut reply = response(&watcher, current.delivered);
                        reply.watch_id = id;
                        if output.send(reply).await.is_err() {
                            return Ok(());
                        }
                    }
                }
            },
        }
        if let Some(target) = pending_progress
            && active.values().all(|watch| watch.delivered >= target)
        {
            let mut reply = response(&watcher, target);
            reply.watch_id = -1;
            if output.send(reply).await.is_err() {
                return Ok(());
            }
            pending_progress = None;
        }
    }
}
