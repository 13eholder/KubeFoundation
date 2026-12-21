// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

mod cluster;
mod kv;
mod lease;
mod watch;

use std::time::Duration;

use bytes::Bytes;
use kubefoundation_core::{Backend, ClusterSession, Config};
use kubefoundation_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use kubefoundation_proto::etcdserverpb::kv_client::KvClient;
use kubefoundation_proto::etcdserverpb::kv_server::KvServer;
use kubefoundation_proto::etcdserverpb::lease_client::LeaseClient;
use kubefoundation_proto::etcdserverpb::lease_server::LeaseServer;
use kubefoundation_proto::etcdserverpb::maintenance_client::MaintenanceClient;
use kubefoundation_proto::etcdserverpb::maintenance_server::MaintenanceServer;
use kubefoundation_proto::etcdserverpb::request_op::Request as OpRequest;
use kubefoundation_proto::etcdserverpb::response_op::Response as OpResponse;
use kubefoundation_proto::etcdserverpb::watch_client::WatchClient;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::WatchServer;
use kubefoundation_proto::etcdserverpb::{
    CompactionRequest, Compare, DeleteRangeRequest, LeaseGrantRequest, PutRequest, RangeRequest,
    RangeResponse, RequestOp, StatusRequest, TxnRequest, TxnResponse, WatchCancelRequest,
    WatchCreateRequest, WatchProgressRequest, WatchRequest, WatchResponse,
};
use kubefoundation_proto::mvccpb::{Event, KeyValue, event::EventType};
use tokio::sync::{mpsc, oneshot, watch as tokio_watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};
use tonic::transport::Channel;
use tonic::{Request, Status, Streaming};

const CLUSTER_FILE: &str = "../var/fdb.cluster";

async fn bounded<T>(action: &str, future: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(12), future)
        .await
        .unwrap_or_else(|_| panic!("{action} timed out"))
}

fn random_cluster() -> u64 {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("getrandom");
    u64::from_le_bytes(bytes) | (1 << 63)
}

fn test_config(cluster_id: u64) -> Config {
    let text = format!(
        "cluster_id = {cluster_id}\n\
         [listen]\nclient = '127.0.0.1:12379'\n\
         [fdb]\ncluster_file = '{CLUSTER_FILE}'\n\
         [watch]\nprogress_interval_ms = 200\n\
         [compactor]\ninterval_ms = 500\n"
    );
    Config::load(&text).unwrap()
}

fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    for idx in (0..end.len()).rev() {
        if end[idx] < 0xff {
            end[idx] += 1;
            end.truncate(idx + 1);
            return end;
        }
    }
    vec![0]
}

enum Control {
    Drain(oneshot::Sender<()>),
    StopBackend(oneshot::Sender<()>),
    Shutdown,
}

struct TestServer {
    task: JoinHandle<()>,
    control: mpsc::UnboundedSender<Control>,
    endpoint: String,
    channel: Channel,
}

impl TestServer {
    async fn start() -> Self {
        Self::start_with_config(test_config(random_cluster())).await
    }

    async fn start_with_config(config: Config) -> Self {
        bounded("start server", async {
            let session = ClusterSession::open(&config).await.unwrap();
            let (_stop_tx, stop_rx) = tokio_watch::channel(false);
            let backend = session.campaign(stop_rx).await.unwrap().unwrap();
            Self::from_backend(backend, &config).await
        })
        .await
    }

    async fn from_backend(mut backend: Backend, cfg: &Config) -> Self {
        let max_decoding = cfg.server.max_request_bytes.saturating_add(512 * 1024);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async {
            let accepted = listener.accept().await.map(|(stream, _)| stream);
            Some((accepted, listener))
        });
        let server = tonic::transport::Server::builder()
            .add_service(
                KvServer::new(backend.kv_service()).max_decoding_message_size(max_decoding),
            )
            .add_service(
                LeaseServer::new(backend.lease_service()).max_decoding_message_size(max_decoding),
            )
            .add_service(
                WatchServer::new(backend.watch_service()).max_decoding_message_size(max_decoding),
            )
            .add_service(
                MaintenanceServer::new(backend.maintenance_service())
                    .max_decoding_message_size(max_decoding),
            );
        let (control, mut commands) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let (stop, stopped) = oneshot::channel();
            let server = server.serve_with_incoming_shutdown(incoming, async {
                let _ = stopped.await;
            });
            tokio::pin!(server);
            let mut stop = Some(stop);
            let mut stopped_backend = false;
            let result = loop {
                tokio::select! {
                    biased;
                    result = backend.wait(), if !stopped_backend => break result,
                    result = &mut server => {
                        result.unwrap();
                        assert!(stop.is_none(), "server exited unexpectedly");
                        break Ok(());
                    }
                    command = commands.recv(), if stop.is_some() => match command {
                        Some(Control::Drain(ack)) => {
                            backend.start_drain();
                            let _ = ack.send(());
                        }
                        Some(Control::StopBackend(ack)) => {
                            backend.request_shutdown();
                            stopped_backend = true;
                            let _ = ack.send(());
                        }
                        Some(Control::Shutdown) | None => {
                            backend.start_drain();
                            stop.take().unwrap().send(()).unwrap();
                        }
                    }
                }
            };
            backend.shutdown().await.unwrap();
            result.unwrap();
        });
        let channel = bounded(
            "connect",
            Channel::from_shared(endpoint.clone()).unwrap().connect(),
        )
        .await
        .unwrap();
        Self {
            task,
            control,
            endpoint,
            channel,
        }
    }

    async fn command(&self, command: fn(oneshot::Sender<()>) -> Control) {
        let (tx, rx) = oneshot::channel();
        self.control.send(command(tx)).unwrap();
        bounded("backend command", rx).await.unwrap();
    }

    fn kv(&self) -> KvClient<Channel> {
        KvClient::new(self.channel.clone())
    }

    fn lease(&self) -> LeaseClient<Channel> {
        LeaseClient::new(self.channel.clone())
    }

    fn maintenance(&self) -> MaintenanceClient<Channel> {
        MaintenanceClient::new(self.channel.clone())
    }

    async fn status(&self) -> Result<kubefoundation_proto::etcdserverpb::StatusResponse, Status> {
        bounded("status", self.maintenance().status(StatusRequest {}))
            .await
            .map(tonic::Response::into_inner)
    }

    async fn cas_create(&self, key: &[u8], value: &[u8]) -> Result<i64, Status> {
        self.cas_create_with_lease(key, value, 0).await
    }

    async fn cas_create_with_lease(
        &self,
        key: &[u8],
        value: &[u8],
        lease: i64,
    ) -> Result<i64, Status> {
        let mut request = put_txn(key, 0, value, lease);
        request.failure.clear();
        let resp = self.txn(request).await?;
        assert!(resp.succeeded);
        Ok(resp.header.unwrap().revision)
    }

    async fn cas_update(
        &self,
        key: &[u8],
        expected_mod: i64,
        value: &[u8],
        lease: i64,
    ) -> Result<TxnResponse, Status> {
        self.txn(put_txn(key, expected_mod, value, lease)).await
    }

    async fn cas_delete(&self, key: &[u8], expected_mod: i64) -> Result<TxnResponse, Status> {
        let delete = OpRequest::RequestDeleteRange(DeleteRangeRequest {
            key: Bytes::copy_from_slice(key),
            ..Default::default()
        });
        self.txn(mod_txn(key, expected_mod, delete)).await
    }

    async fn txn(&self, req: TxnRequest) -> Result<TxnResponse, Status> {
        let is_put = matches!(&req.success[0].request, Some(OpRequest::RequestPut(_)));
        let failure = req.failure.first().map(|op| match &op.request {
            Some(OpRequest::RequestRange(get)) => get.key.clone(),
            _ => panic!("unexpected failure branch"),
        });
        let resp = bounded("txn", self.kv().txn(req)).await?.into_inner();
        assert!(resp.header.unwrap().revision > 0);
        if !resp.succeeded && failure.is_none() {
            assert!(resp.responses.is_empty());
            return Ok(resp);
        }
        assert_eq!(resp.responses.len(), 1);
        match resp.responses[0].response.as_ref().unwrap() {
            OpResponse::ResponsePut(put) if resp.succeeded && is_put => {
                assert_eq!(put.header, resp.header);
                assert!(put.prev_kv.is_none());
            }
            OpResponse::ResponseDeleteRange(del) if resp.succeeded && !is_put => {
                assert_eq!(del.header, resp.header);
                assert!(del.prev_kvs.is_empty());
                assert!((0..=1).contains(&del.deleted));
            }
            OpResponse::ResponseRange(range) if !resp.succeeded => {
                assert_eq!(range.header, resp.header);
                assert_point(range, &failure.unwrap());
            }
            _ => panic!("wrong transaction branch or operation"),
        }
        Ok(resp)
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse, Status> {
        bounded("range", self.kv().range(req))
            .await
            .map(tonic::Response::into_inner)
    }

    async fn get(&self, key: &[u8], revision: i64) -> Result<(i64, Option<KeyValue>), Status> {
        let resp = self
            .range(RangeRequest {
                key: Bytes::copy_from_slice(key),
                revision,
                ..Default::default()
            })
            .await?;
        assert_point(&resp, key);
        let rev = resp.header.unwrap().revision;
        Ok((rev, resp.kvs.into_iter().next()))
    }

    async fn count(&self, start: &[u8], end: &[u8], revision: i64) -> Result<(i64, i64), Status> {
        let resp = self
            .range(RangeRequest {
                key: Bytes::copy_from_slice(start),
                range_end: Bytes::copy_from_slice(end),
                revision,
                count_only: true,
                ..Default::default()
            })
            .await?;
        assert!(resp.kvs.is_empty() && !resp.more);
        Ok((resp.header.unwrap().revision, resp.count))
    }

    async fn compact(&self, revision: i64, physical: bool) -> Result<i64, Status> {
        let resp = bounded(
            "compact",
            self.kv().compact(CompactionRequest { revision, physical }),
        )
        .await?
        .into_inner();
        Ok(resp.header.unwrap().revision)
    }

    async fn grant(&self, ttl: i64) -> Result<i64, Status> {
        let resp = bounded(
            "lease grant",
            self.lease().lease_grant(LeaseGrantRequest { ttl, id: 0 }),
        )
        .await?
        .into_inner();
        assert!(resp.id > 0);
        assert_eq!(resp.header.unwrap().revision, resp.id);
        assert!(resp.error.is_empty());
        assert_eq!(resp.ttl, ttl.max(5));
        Ok(resp.id)
    }

    async fn watch_stream(&self) -> (mpsc::Sender<WatchRequest>, WatchRx) {
        self.try_watch(self.channel.clone()).await.unwrap()
    }

    async fn slow_watch_stream(&self) -> (mpsc::Sender<WatchRequest>, WatchRx) {
        let endpoint = tonic::transport::Endpoint::from_shared(self.endpoint.clone())
            .unwrap()
            .http2_adaptive_window(false)
            .initial_stream_window_size(16 * 1024)
            .initial_connection_window_size(16 * 1024);
        self.try_watch(
            bounded("slow watch connect", endpoint.connect())
                .await
                .unwrap(),
        )
        .await
        .unwrap()
    }

    async fn try_watch(
        &self,
        channel: Channel,
    ) -> Result<(mpsc::Sender<WatchRequest>, WatchRx), Status> {
        let mut client = WatchClient::new(channel);
        let (tx, rx) = mpsc::channel(16);
        let input =
            futures::stream::unfold(rx, |mut rx| async { rx.recv().await.map(|msg| (msg, rx)) });
        let mut req = Request::new(input);
        req.metadata_mut()
            .insert("hasleader", "true".parse().unwrap());
        let stream = bounded("open watch", client.watch(req)).await?.into_inner();
        Ok((
            tx,
            WatchRx {
                stream,
                deadline: Instant::now() + Duration::from_secs(20),
            },
        ))
    }

    async fn shutdown(mut self) {
        let _ = self.control.send(Control::Shutdown);
        tokio::time::timeout(Duration::from_secs(5), &mut self.task)
            .await
            .unwrap()
            .unwrap();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn assert_point(resp: &RangeResponse, key: &[u8]) {
    assert!(!resp.more);
    assert_eq!(resp.count, resp.kvs.len() as i64);
    assert!(resp.kvs.len() <= 1);
    if let Some(kv) = resp.kvs.first() {
        assert_eq!(kv.key, key);
        assert!(kv.mod_revision <= resp.header.unwrap().revision);
    }
}

fn else_get(resp: &TxnResponse) -> Option<&KeyValue> {
    assert!(!resp.succeeded);
    let Some(OpResponse::ResponseRange(range)) = &resp.responses[0].response else {
        panic!("expected else-get");
    };
    range.kvs.first()
}

fn put_txn(key: &[u8], expected_mod: i64, value: &[u8], lease: i64) -> TxnRequest {
    mod_txn(
        key,
        expected_mod,
        OpRequest::RequestPut(PutRequest {
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
            lease,
            ..Default::default()
        }),
    )
}

fn mod_txn(key: &[u8], expected_mod: i64, op: OpRequest) -> TxnRequest {
    TxnRequest {
        compare: vec![Compare {
            result: CompareResult::Equal as i32,
            target: CompareTarget::Mod as i32,
            key: Bytes::copy_from_slice(key),
            target_union: Some(TargetUnion::ModRevision(expected_mod)),
            range_end: Bytes::new(),
        }],
        success: vec![RequestOp { request: Some(op) }],
        failure: vec![RequestOp {
            request: Some(OpRequest::RequestRange(RangeRequest {
                key: Bytes::copy_from_slice(key),
                ..Default::default()
            })),
        }],
    }
}

fn created_kv(key: &[u8], value: &[u8], revision: i64) -> KeyValue {
    KeyValue {
        key: Bytes::copy_from_slice(key),
        value: Bytes::copy_from_slice(value),
        create_revision: revision,
        mod_revision: revision,
        version: 1,
        lease: 0,
    }
}

fn put_event(kv: KeyValue, prev_kv: Option<KeyValue>) -> Event {
    Event {
        r#type: EventType::Put as i32,
        kv: Some(kv),
        prev_kv,
    }
}

fn delete_event(key: &[u8], revision: i64, prev_kv: Option<KeyValue>) -> Event {
    Event {
        r#type: EventType::Delete as i32,
        kv: Some(KeyValue {
            key: Bytes::copy_from_slice(key),
            mod_revision: revision,
            ..Default::default()
        }),
        prev_kv,
    }
}

fn watch_create(key: &[u8], range_end: &[u8], start_revision: i64, prev_kv: bool) -> WatchRequest {
    watch_create_with_progress(key, range_end, start_revision, prev_kv, false)
}

fn watch_create_with_progress(
    key: &[u8],
    range_end: &[u8],
    start_revision: i64,
    prev_kv: bool,
    progress_notify: bool,
) -> WatchRequest {
    WatchRequest {
        request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
            key: Bytes::copy_from_slice(key),
            range_end: Bytes::copy_from_slice(range_end),
            start_revision,
            prev_kv,
            progress_notify,
            ..Default::default()
        })),
    }
}

fn watch_cancel(watch_id: i64) -> WatchRequest {
    WatchRequest {
        request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest { watch_id })),
    }
}

fn watch_progress() -> WatchRequest {
    WatchRequest {
        request_union: Some(RequestUnion::ProgressRequest(WatchProgressRequest {})),
    }
}

#[derive(Debug)]
struct WatchRx {
    stream: Streaming<WatchResponse>,
    deadline: Instant,
}

impl WatchRx {
    async fn message(&mut self) -> Result<Option<WatchResponse>, Status> {
        timeout_at(self.deadline, self.stream.message())
            .await
            .expect("watch scenario timed out")
    }
}

async fn recv_watch(stream: &mut WatchRx) -> WatchResponse {
    let msg = stream
        .message()
        .await
        .expect("watch stream error")
        .expect("watch stream closed unexpectedly");
    assert!(msg.header.unwrap().revision > 0);
    assert!(!msg.fragment && msg.cancel_reason.is_empty());
    assert!(!(msg.created && msg.canceled));
    if msg.created || msg.canceled {
        assert!(msg.events.is_empty());
    }
    if !msg.canceled {
        assert_eq!(msg.compact_revision, 0);
    }
    if msg.created || msg.canceled || !msg.events.is_empty() {
        assert!(msg.watch_id >= 0);
    }
    msg
}

async fn watch_id(rx: &mut WatchRx) -> i64 {
    let msg = recv_watch(rx).await;
    assert!(msg.created);
    msg.watch_id
}

fn assert_progress(msg: &WatchResponse, id: i64, min_revision: i64) -> i64 {
    assert!(!msg.created && !msg.canceled && msg.events.is_empty());
    assert_eq!(msg.watch_id, id);
    let revision = msg.header.unwrap().revision;
    assert!(
        revision >= min_revision,
        "progress {revision} behind {min_revision}"
    );
    revision
}

async fn events_through_progress(
    tx: &mpsc::Sender<WatchRequest>,
    rx: &mut WatchRx,
    id: i64,
    min_revision: i64,
) -> Vec<Event> {
    tx.send(watch_progress()).await.unwrap();
    let mut events = Vec::new();
    loop {
        let msg = recv_watch(rx).await;
        if msg.events.is_empty() {
            assert_progress(&msg, -1, min_revision);
            return events;
        }
        assert_eq!(msg.watch_id, id);
        events.extend(msg.events);
    }
}
