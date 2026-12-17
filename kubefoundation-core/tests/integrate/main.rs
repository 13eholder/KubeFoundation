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
use kubefoundation_proto::etcdserverpb::watch_client::WatchClient;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::WatchServer;
use kubefoundation_proto::etcdserverpb::{
    CompactionRequest, Compare, DeleteRangeRequest, LeaseGrantRequest, PutRequest, RangeRequest,
    RangeResponse, RequestOp, StatusRequest, TxnRequest, TxnResponse, WatchCancelRequest,
    WatchCreateRequest, WatchProgressRequest, WatchRequest, WatchResponse,
};
use kubefoundation_proto::mvccpb::KeyValue;
use tokio::sync::{mpsc, oneshot, watch as tokio_watch};
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::{Request, Status, Streaming};

const CLUSTER_FILE: &str = "../var/fdb.cluster";
const TEST_MAX_DECODING_BYTES: usize = 4 * 1024 * 1024 + 512 * 1024;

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
    Drain,
    StopBackend,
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
        let session = ClusterSession::open(&config).await.unwrap();
        let (_stop_tx, stop_rx) = tokio_watch::channel(false);
        let backend = session.campaign(stop_rx).await.unwrap().unwrap();
        Self::from_backend(backend).await
    }

    async fn from_backend(mut backend: Backend) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async {
            let accepted = listener.accept().await.map(|(stream, _)| stream);
            Some((accepted, listener))
        });
        let server = tonic::transport::Server::builder()
            .add_service(
                KvServer::new(backend.kv_service())
                    .max_decoding_message_size(TEST_MAX_DECODING_BYTES),
            )
            .add_service(
                LeaseServer::new(backend.lease_service())
                    .max_decoding_message_size(TEST_MAX_DECODING_BYTES),
            )
            .add_service(
                WatchServer::new(backend.watch_service())
                    .max_decoding_message_size(TEST_MAX_DECODING_BYTES),
            )
            .add_service(
                MaintenanceServer::new(backend.maintenance_service())
                    .max_decoding_message_size(TEST_MAX_DECODING_BYTES),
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
                        Some(Control::Drain) => backend.start_drain(),
                        Some(Control::StopBackend) => {
                            backend.request_shutdown();
                            stopped_backend = true;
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
        let channel = Channel::from_shared(endpoint.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        Self {
            task,
            control,
            endpoint,
            channel,
        }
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
        self.maintenance()
            .status(StatusRequest {})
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
        let resp = self
            .txn(TxnRequest {
                compare: vec![Compare {
                    result: CompareResult::Equal as i32,
                    target: CompareTarget::Mod as i32,
                    key: Bytes::copy_from_slice(key),
                    target_union: Some(TargetUnion::ModRevision(0)),
                    range_end: Bytes::new(),
                }],
                success: vec![RequestOp {
                    request: Some(OpRequest::RequestPut(PutRequest {
                        key: Bytes::copy_from_slice(key),
                        value: Bytes::copy_from_slice(value),
                        lease,
                        ..Default::default()
                    })),
                }],
                failure: vec![],
            })
            .await?;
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
        self.txn(TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Mod as i32,
                key: Bytes::copy_from_slice(key),
                target_union: Some(TargetUnion::ModRevision(expected_mod)),
                range_end: Bytes::new(),
            }],
            success: vec![RequestOp {
                request: Some(OpRequest::RequestPut(PutRequest {
                    key: Bytes::copy_from_slice(key),
                    value: Bytes::copy_from_slice(value),
                    lease,
                    ..Default::default()
                })),
            }],
            failure: vec![RequestOp {
                request: Some(OpRequest::RequestRange(RangeRequest {
                    key: Bytes::copy_from_slice(key),
                    ..Default::default()
                })),
            }],
        })
        .await
    }

    async fn cas_delete(&self, key: &[u8], expected_mod: i64) -> Result<TxnResponse, Status> {
        self.txn(TxnRequest {
            compare: vec![Compare {
                result: CompareResult::Equal as i32,
                target: CompareTarget::Mod as i32,
                key: Bytes::copy_from_slice(key),
                target_union: Some(TargetUnion::ModRevision(expected_mod)),
                range_end: Bytes::new(),
            }],
            success: vec![RequestOp {
                request: Some(OpRequest::RequestDeleteRange(DeleteRangeRequest {
                    key: Bytes::copy_from_slice(key),
                    ..Default::default()
                })),
            }],
            failure: vec![RequestOp {
                request: Some(OpRequest::RequestRange(RangeRequest {
                    key: Bytes::copy_from_slice(key),
                    ..Default::default()
                })),
            }],
        })
        .await
    }

    async fn txn(&self, req: TxnRequest) -> Result<TxnResponse, Status> {
        self.kv().txn(req).await.map(tonic::Response::into_inner)
    }

    async fn range(&self, req: RangeRequest) -> Result<RangeResponse, Status> {
        self.kv().range(req).await.map(tonic::Response::into_inner)
    }

    async fn get(&self, key: &[u8], revision: i64) -> Result<(i64, Option<KeyValue>), Status> {
        let resp = self
            .range(RangeRequest {
                key: Bytes::copy_from_slice(key),
                revision,
                ..Default::default()
            })
            .await?;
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
        Ok((resp.header.unwrap().revision, resp.count))
    }

    async fn compact(&self, revision: i64, physical: bool) -> Result<i64, Status> {
        let resp = self
            .kv()
            .compact(CompactionRequest { revision, physical })
            .await?
            .into_inner();
        Ok(resp.header.unwrap().revision)
    }

    async fn grant(&self, ttl: i64) -> Result<i64, Status> {
        let resp = self
            .lease()
            .lease_grant(LeaseGrantRequest { ttl, id: 0 })
            .await?
            .into_inner();
        Ok(resp.id)
    }

    async fn watch_stream(&self) -> (mpsc::Sender<WatchRequest>, Streaming<WatchResponse>) {
        let mut client = WatchClient::connect(self.endpoint.clone()).await.unwrap();
        let (tx, rx) = mpsc::channel(16);
        let input =
            futures::stream::unfold(rx, |mut rx| async { rx.recv().await.map(|msg| (msg, rx)) });
        let mut req = Request::new(input);
        req.metadata_mut()
            .insert("hasleader", "true".parse().unwrap());
        let output = client.watch(req).await.unwrap().into_inner();
        (tx, output)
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

fn watch_create(key: &[u8], range_end: &[u8], start_revision: i64, prev_kv: bool) -> WatchRequest {
    WatchRequest {
        request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
            key: Bytes::copy_from_slice(key),
            range_end: Bytes::copy_from_slice(range_end),
            start_revision,
            prev_kv,
            ..Default::default()
        })),
    }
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

async fn recv_watch(stream: &mut Streaming<WatchResponse>) -> WatchResponse {
    tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("watch recv timed out")
        .expect("watch stream error")
        .expect("watch stream closed unexpectedly")
}
