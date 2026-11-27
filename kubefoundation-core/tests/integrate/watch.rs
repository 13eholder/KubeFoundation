use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::maintenance_server::MaintenanceServer;
use kubefoundation_proto::etcdserverpb::watch_client::WatchClient;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::WatchServer;
use kubefoundation_proto::etcdserverpb::{
    WatchCreateRequest, WatchProgressRequest, WatchRequest, WatchResponse,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tonic::{Request, Streaming};

pub(super) use super::{
    bootstrap_backend, bootstrap_backend_with_watch, delete_txn, fdb, keys_in_bucket, lease_record,
    random_cluster, shared_store,
};
use crate::Backend;
use crate::command::ChangePageLimit;
use crate::config::WatchConfig;
use crate::lessor::Lessor;
use crate::mvcc::Mvcc;
use crate::watcher::{StreamMsg, WatchStreamControl, WatchStreamReceiver, Watcher};

pub(super) fn page_limit() -> ChangePageLimit {
    let cfg = WatchConfig::default();
    ChangePageLimit {
        page_bytes: cfg.page_bytes,
        bucket_page: cfg.bucket_page,
    }
}

pub(super) async fn new_watcher(
    store: &Arc<Mvcc>,
    stopped: watch::Receiver<bool>,
    config: WatchConfig,
) -> Arc<Watcher> {
    let head = store.current_revision().await.unwrap();
    Arc::new(Watcher::new(
        Arc::clone(store),
        Arc::clone(store.commit_tracker()),
        head,
        stopped,
        config,
    ))
}

pub(super) struct Server {
    pub(super) backend: Option<Backend>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
    stop: Option<oneshot::Sender<()>>,
    pub(super) store: Arc<Mvcc>,
    pub(super) lessor: Arc<Lessor>,
    pub(super) endpoint: String,
}

impl Server {
    pub(super) async fn start() -> Self {
        let cluster = random_cluster();
        let backend = bootstrap_backend(fdb(), cluster).await.unwrap();
        Self::from_backend(backend).await
    }

    pub(super) async fn start_with_watch(watch: WatchConfig) -> Self {
        let cluster = random_cluster();
        let backend = bootstrap_backend_with_watch(fdb(), cluster, watch)
            .await
            .unwrap();
        Self::from_backend(backend).await
    }

    pub(super) async fn from_backend(backend: Backend) -> Self {
        let store = Arc::clone(&backend.mvcc);
        let lessor = Arc::clone(&backend.lessor);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async {
            let accepted = listener.accept().await.map(|(stream, _)| stream);
            Some((accepted, listener))
        });
        let server = tonic::transport::Server::builder()
            .add_service(WatchServer::new(backend.watch_service()))
            .add_service(MaintenanceServer::new(backend.maintenance_service()));
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(server.serve_with_incoming_shutdown(incoming, async {
            let _ = stopped.await;
        }));
        Self {
            backend: Some(backend),
            task,
            stop: Some(stop),
            store,
            lessor,
            endpoint,
        }
    }

    pub(super) async fn stream(&self) -> (mpsc::Sender<WatchRequest>, Streaming<WatchResponse>) {
        let mut client = WatchClient::connect(self.endpoint.clone()).await.unwrap();
        let (sender, receiver) = mpsc::channel(8);
        let input = futures::stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|message| (message, receiver))
        });
        let mut request = Request::new(input);
        request
            .metadata_mut()
            .insert("hasleader", "true".parse().unwrap());
        let output = client.watch(request).await.unwrap().into_inner();
        (sender, output)
    }

    pub(super) async fn finish(mut self) {
        self.backend.as_ref().unwrap().request_shutdown();
        let _ = self.stop.take().unwrap().send(());
        tokio::time::timeout(Duration::from_secs(5), &mut self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.backend.take().unwrap().shutdown().await.unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(backend) = &self.backend {
            backend.request_shutdown();
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.task.abort();
    }
}

pub(super) fn create(key: &[u8], end: &[u8], revision: i64) -> WatchRequest {
    WatchRequest {
        request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
            key: Bytes::copy_from_slice(key),
            range_end: Bytes::copy_from_slice(end),
            start_revision: revision,
            prev_kv: true,
            ..Default::default()
        })),
    }
}

pub(super) async fn receive(stream: &mut Streaming<WatchResponse>) -> WatchResponse {
    tokio::time::timeout(Duration::from_secs(15), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

pub(super) async fn progress(sender: &mpsc::Sender<WatchRequest>) {
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::ProgressRequest(WatchProgressRequest {})),
        })
        .await
        .unwrap();
}

pub(super) async fn wait_head_or_tailer(
    watcher: &Watcher,
    target: i64,
    tailer: &mut JoinHandle<Result<(), crate::Error>>,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = watcher.wait_head(target) => {}
            res = tailer => panic!("tailer exited early: {res:?}"),
        }
    })
    .await
    .unwrap();
}

pub(super) async fn bootstrap_unstarted(
    watch: WatchConfig,
) -> (
    u64,
    Arc<Mvcc>,
    Arc<Lessor>,
    Arc<Watcher>,
    watch::Sender<bool>,
) {
    let cluster_id = random_cluster();
    let cluster = crate::cluster_meta::ClusterDb::open(fdb(), cluster_id)
        .await
        .unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let leadership = crate::election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        crate::config::ElectionConfig::default(),
        stop_rx.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
    let commit_tracker = Arc::new(crate::commit::CommitTracker::new(
        initial_head,
        watch.publish_buffer_bytes,
    ));
    let mvcc = Arc::new(Mvcc::open_leader(
        cluster,
        Arc::clone(&leadership.fence),
        crate::config::MvccConfig::default(),
        Arc::clone(&commit_tracker),
        compact,
    ));
    let lessor = Arc::new(Lessor::new(
        Arc::clone(&mvcc),
        crate::config::LeaseConfig::default(),
    ));
    let watcher = Arc::new(Watcher::new(
        Arc::clone(&mvcc),
        commit_tracker,
        initial_head,
        stop_rx,
        watch,
    ));
    (cluster_id, mvcc, lessor, watcher, stop_tx)
}

pub(super) async fn drain_events_until_progress(
    control: &WatchStreamControl,
    receiver: &mut WatchStreamReceiver,
    min_progress: i64,
    allow_canceled: bool,
) -> Vec<crate::command::Event> {
    control.progress().await.unwrap();
    let mut events = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(10), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { events: batch, .. } => events.extend(batch),
            StreamMsg::Progress { revision, .. } if revision >= min_progress => return events,
            StreamMsg::Progress { .. } | StreamMsg::Created { .. } => {}
            StreamMsg::Canceled { .. } if allow_canceled => return events,
            StreamMsg::Canceled { .. } => panic!("unexpected Canceled during drain"),
        }
    }
}

pub(super) struct LagRecorderState {
    pub(super) lags: std::sync::Mutex<Vec<(std::time::Instant, f64)>>,
    pub(super) hydrate_ops: std::sync::atomic::AtomicU64,
    pub(super) recent_hits: std::sync::atomic::AtomicU64,
    pub(super) lagged_resyncs: std::sync::atomic::AtomicU64,
}

struct LagGaugeHandle(Arc<LagRecorderState>);

impl metrics::GaugeFn for LagGaugeHandle {
    fn increment(&self, _value: f64) {}
    fn decrement(&self, _value: f64) {}
    fn set(&self, value: f64) {
        self.0
            .lags
            .lock()
            .unwrap()
            .push((std::time::Instant::now(), value));
    }
}

struct HydrateCounterHandle(Arc<LagRecorderState>);

impl metrics::CounterFn for HydrateCounterHandle {
    fn increment(&self, value: u64) {
        self.0
            .hydrate_ops
            .fetch_add(value, std::sync::atomic::Ordering::Relaxed);
    }

    fn absolute(&self, _value: u64) {}
}

struct RecentHitCounterHandle(Arc<LagRecorderState>);

impl metrics::CounterFn for RecentHitCounterHandle {
    fn increment(&self, value: u64) {
        self.0
            .recent_hits
            .fetch_add(value, std::sync::atomic::Ordering::Relaxed);
    }

    fn absolute(&self, _value: u64) {}
}

struct LaggedResyncCounterHandle(Arc<LagRecorderState>);

impl metrics::CounterFn for LaggedResyncCounterHandle {
    fn increment(&self, value: u64) {
        self.0
            .lagged_resyncs
            .fetch_add(value, std::sync::atomic::Ordering::Relaxed);
    }

    fn absolute(&self, _value: u64) {}
}

pub(super) struct LagRecorder(Arc<LagRecorderState>);

impl metrics::Recorder for LagRecorder {
    fn describe_counter(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _key: metrics::KeyName,
        _unit: Option<metrics::Unit>,
        _description: metrics::SharedString,
    ) {
    }

    fn register_counter(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Counter {
        if key.name() == "kubefoundation_tx_fdb_ops_total"
            && key
                .labels()
                .any(|l| l.key() == "op" && l.value() == "watch_hydrate")
        {
            return metrics::Counter::from_arc(Arc::new(HydrateCounterHandle(Arc::clone(&self.0))));
        }
        if key.name() == "kubefoundation_watch_recent_lookups_total"
            && key
                .labels()
                .any(|l| l.key() == "result" && l.value() == "hit")
        {
            return metrics::Counter::from_arc(Arc::new(RecentHitCounterHandle(Arc::clone(
                &self.0,
            ))));
        }
        if key.name() == "kubefoundation_watch_lagged_resync_total" {
            return metrics::Counter::from_arc(Arc::new(LaggedResyncCounterHandle(Arc::clone(
                &self.0,
            ))));
        }
        metrics::Counter::noop()
    }

    fn register_gauge(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Gauge {
        if key.name() == "kubefoundation_watch_buffer_lag_seconds" {
            return metrics::Gauge::from_arc(Arc::new(LagGaugeHandle(Arc::clone(&self.0))));
        }
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

#[path = "watch/backpressure.rs"]
mod backpressure;
#[path = "watch/progress.rs"]
mod progress;
#[path = "watch/publisher.rs"]
mod publisher;
#[path = "watch/stream.rs"]
mod stream;
#[path = "watch/sync.rs"]
mod sync;
