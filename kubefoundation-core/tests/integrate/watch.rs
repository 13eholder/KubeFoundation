use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::maintenance_client::MaintenanceClient;
use kubefoundation_proto::etcdserverpb::maintenance_server::MaintenanceServer;
use kubefoundation_proto::etcdserverpb::watch_client::WatchClient;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::watch_server::WatchServer;
use kubefoundation_proto::etcdserverpb::{
    StatusRequest, WatchCancelRequest, WatchCreateRequest, WatchProgressRequest, WatchRequest,
    WatchResponse,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tonic::{Code, Request, Streaming};

use super::{
    await_reclaimed, bootstrap_backend, bootstrap_backend_with_watch, fdb, leased_put, new_store,
    pods_query, put_txn, random_cluster, step_down_store, write_multi_put,
};
use crate::Backend;
use crate::command::{ChangePageLimit, EventType, KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::lessor::Lessor;
use crate::mvcc::{ExpiredLease, Mvcc, RevokeStep};
use crate::util::now_ms;
use crate::watcher::{
    StreamMsg, SyncMsg, WatchStreamControl, WatchStreamReceiver, Watcher, sync_task,
};

fn page_limit() -> ChangePageLimit {
    let cfg = WatchConfig::default();
    ChangePageLimit {
        page_bytes: cfg.page_bytes,
        bucket_page: cfg.bucket_page,
    }
}

async fn new_watcher(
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

struct Server {
    backend: Option<Backend>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
    stop: Option<oneshot::Sender<()>>,
    store: Arc<Mvcc>,
    lessor: Arc<Lessor>,
    endpoint: String,
}

impl Server {
    async fn start() -> Self {
        let cluster = random_cluster();
        let backend = bootstrap_backend(fdb(), cluster).await.unwrap();
        Self::from_backend(backend).await
    }

    async fn start_with_watch(watch: WatchConfig) -> Self {
        let cluster = random_cluster();
        let backend = bootstrap_backend_with_watch(fdb(), cluster, watch)
            .await
            .unwrap();
        Self::from_backend(backend).await
    }

    async fn from_backend(backend: Backend) -> Self {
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

    async fn stream(&self) -> (mpsc::Sender<WatchRequest>, Streaming<WatchResponse>) {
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

    async fn finish(mut self) {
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

fn create(key: &[u8], end: &[u8], revision: i64) -> WatchRequest {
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

async fn receive(stream: &mut Streaming<WatchResponse>) -> WatchResponse {
    tokio::time::timeout(Duration::from_secs(15), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn progress(sender: &mpsc::Sender<WatchRequest>) {
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::ProgressRequest(WatchProgressRequest {})),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn test_watch_log_order() {
    let store = new_store().await;
    let initial = store.current_revision().await.unwrap();
    let mut expected = Vec::new();
    let mut revision = 0;
    for i in 0..40 {
        revision = store
            .cas_txn(put_txn(b"/registry/pods/hot", &[i], revision))
            .await
            .unwrap()
            .revision;
        expected.push(revision);
        if i % 3 == 0 {
            let key = format!("/registry/pods/other-{i}");
            expected.push(
                store
                    .cas_txn(put_txn(key.as_bytes(), b"other", 0))
                    .await
                    .unwrap()
                    .revision,
            );
        }
    }
    let target = store.current_revision().await.unwrap();
    let mut next = initial + 1;
    let mut revisions = Vec::new();
    while next <= target {
        let page = store
            .change_page(next, target, None, true, page_limit())
            .await
            .unwrap();
        assert!(page.revision >= next);
        for event in page.events {
            assert!(event.kv.mod_revision <= page.revision);
            revisions.push(event.kv.mod_revision);
        }
        next = page.revision + 1;
    }
    assert_eq!(revisions, expected);
    let hot = KeySpan::Point(Bytes::from_static(b"/registry/pods/hot"));
    let page = store
        .change_page(initial + 1, target, Some(&hot), true, page_limit())
        .await
        .unwrap();
    assert_eq!(page.events.len(), 15);
    assert!(
        page.events
            .iter()
            .all(|e| e.kv.key == b"/registry/pods/hot"[..])
    );
}

#[tokio::test]
async fn test_watch_event_versions() {
    use super::delete_txn;

    let store = new_store().await;
    let key = b"/registry/pods/events";
    let lease = store.put_lease(60, now_ms() + 60_000).await.unwrap();
    let first = store
        .cas_txn(leased_put(key, b"", 0, lease))
        .await
        .unwrap()
        .revision;
    let value: Vec<u8> = (0..(256 * 1024 + 13)).map(|i| (i % 251) as u8).collect();
    let second = store
        .cas_txn(put_txn(key, &value, first))
        .await
        .unwrap()
        .revision;
    assert!(
        !store
            .cas_txn(put_txn(key, b"wrong", first))
            .await
            .unwrap()
            .succeeded
    );
    let deleted = store
        .cas_txn(delete_txn(key, second))
        .await
        .unwrap()
        .revision;
    store.cas_txn(delete_txn(key, 0)).await.unwrap();
    let recreated = store
        .cas_txn(put_txn(key, b"new", 0))
        .await
        .unwrap()
        .revision;
    let page = store
        .change_page(
            first,
            store.current_revision().await.unwrap(),
            None,
            true,
            page_limit(),
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 4);
    let initial = &page.events[0].kv;
    assert_eq!(
        (
            initial.create_revision,
            initial.mod_revision,
            initial.version,
            initial.lease
        ),
        (first, first, 1, lease)
    );
    assert!(initial.value.is_empty());
    assert!(page.events[0].prev_kv.is_none());
    assert_eq!(page.events[1].prev_kv.as_ref(), Some(initial));
    assert_eq!(page.events[1].kv.value.as_ref(), value);
    let deletion = &page.events[2];
    assert_eq!(deletion.kind, EventType::Delete);
    let kv = &deletion.kv;
    assert_eq!(
        (kv.mod_revision, kv.version, kv.lease, kv.create_revision),
        (deleted, 0, 0, 0)
    );
    assert!(kv.value.is_empty());
    assert_eq!(deletion.prev_kv.as_ref().unwrap().mod_revision, second);
    assert_eq!(deletion.prev_kv.as_ref().unwrap().value.as_ref(), value);
    let new = &page.events[3];
    assert!(new.prev_kv.is_none());
    assert_eq!((new.kv.create_revision, new.kv.version), (recreated, 1));
}

#[tokio::test]
async fn test_watch_list_handoff_progress() {
    let server = Server::start().await;
    let key = b"/registry/pods/handoff";
    let first = server
        .store
        .cas_txn(put_txn(key, b"initial", 0))
        .await
        .unwrap()
        .revision;
    let listed = server.store.range(pods_query(false, 0)).await.unwrap();
    let mut expected = Vec::new();
    let mut latest = first;
    for i in 0..24u8 {
        latest = server
            .store
            .cas_txn(put_txn(key, &[i], latest))
            .await
            .unwrap()
            .revision;
        expected.push(latest);
    }
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(
            b"/registry/pods/",
            b"/registry/pods0",
            listed.revision + 1,
        ))
        .await
        .unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);
    let store = Arc::clone(&server.store);
    let writer = tokio::spawn(async move {
        let mut revisions = Vec::new();
        for i in 24..48u8 {
            latest = store
                .cas_txn(put_txn(key, &[i], latest))
                .await
                .unwrap()
                .revision;
            revisions.push(latest);
        }
        revisions
    });
    let mut actual = Vec::new();
    while actual.len() < 48 {
        let response = receive(&mut output).await;
        assert!(!response.canceled);
        for event in response.events {
            let kv = event.kv.unwrap();
            assert_eq!(
                event.prev_kv.unwrap().mod_revision,
                actual.last().copied().unwrap_or(first)
            );
            actual.push(kv.mod_revision);
        }
    }
    expected.extend(writer.await.unwrap());
    assert_eq!(actual, expected);
    let unrelated = server
        .store
        .cas_txn(put_txn(b"/unrelated", b"outside", 0))
        .await
        .unwrap()
        .revision;
    progress(&sender).await;
    let barrier = receive(&mut output).await;
    assert_eq!(barrier.watch_id, -1);
    assert!(barrier.events.is_empty());
    assert!(barrier.header.unwrap().revision >= unrelated);
    let resume = expected.last().copied().unwrap() + 1;
    drop(output);
    drop(sender);
    let new = server
        .store
        .cas_txn(put_txn(key, b"resume", *expected.last().unwrap()))
        .await
        .unwrap()
        .revision;
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", resume)).await.unwrap();
    assert!(receive(&mut output).await.created);
    let event = receive(&mut output).await.events.remove(0);
    assert_eq!(event.kv.unwrap().mod_revision, new);
    assert_eq!(
        event.prev_kv.unwrap().mod_revision,
        *expected.last().unwrap()
    );
    server.finish().await;
    let error = tokio::time::timeout(Duration::from_secs(5), output.message())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
}

#[tokio::test]
async fn test_watch_compact_boundary() {
    let server = Server::start().await;
    let key = b"/registry/pods/compact-watch";
    let revision = server
        .store
        .cas_txn(put_txn(key, b"kept", 0))
        .await
        .unwrap()
        .revision;
    server.store.compact(revision).await.unwrap();
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", revision - 1)).await.unwrap();
    assert!(receive(&mut output).await.created);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.compact_revision, revision);
    sender.send(create(key, b"", revision)).await.unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);
    let event = receive(&mut output).await;
    assert_eq!(event.watch_id, created.watch_id);
    assert_eq!(event.events[0].kv.as_ref().unwrap().mod_revision, revision);
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: created.watch_id,
            })),
        })
        .await
        .unwrap();
    assert!(receive(&mut output).await.canceled);
    sender.send(create(key, b"", revision + 1)).await.unwrap();
    assert!(receive(&mut output).await.created);
    progress(&sender).await;
    let barrier = receive(&mut output).await;
    assert!(barrier.events.is_empty());
    assert_eq!(barrier.watch_id, -1);
    assert!(barrier.header.unwrap().revision > revision);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_multi_cancel_future() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender.send(create(b"a", b"", 0)).await.unwrap();
    let a = receive(&mut output).await.watch_id;
    sender.send(create(b"b", b"\0", 0)).await.unwrap();
    let b = receive(&mut output).await.watch_id;
    assert_ne!(a, b);
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: a,
            })),
        })
        .await
        .unwrap();
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, a);
    server
        .store
        .cas_txn(put_txn(b"a", b"ignored", 0))
        .await
        .unwrap();
    let written = server
        .store
        .cas_txn(put_txn(b"c", b"kept", 0))
        .await
        .unwrap()
        .revision;
    let event = receive(&mut output).await;
    assert_eq!(event.watch_id, b);
    assert_eq!(event.events[0].kv.as_ref().unwrap().mod_revision, written);
    progress(&sender).await;
    assert_eq!(receive(&mut output).await.watch_id, -1);
    sender.send(create(b"future", b"", i64::MAX)).await.unwrap();
    let future = receive(&mut output).await;
    assert!(future.created && !future.canceled);
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: future.watch_id,
            })),
        })
        .await
        .unwrap();
    assert!(receive(&mut output).await.canceled);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_invalid_create() {
    let server = Server::start().await;
    let base = WatchCreateRequest {
        key: Bytes::from_static(b"key"),
        ..Default::default()
    };
    for (request, code) in [
        (WatchCreateRequest::default(), Code::InvalidArgument),
        (
            WatchCreateRequest {
                start_revision: -1,
                ..base.clone()
            },
            Code::InvalidArgument,
        ),
        (
            WatchCreateRequest {
                watch_id: -1,
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                watch_id: 5,
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                fragment: true,
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                filters: vec![0],
                ..base.clone()
            },
            Code::Unimplemented,
        ),
        (
            WatchCreateRequest {
                filters: vec![99],
                ..base
            },
            Code::Unimplemented,
        ),
    ] {
        let (sender, mut output) = server.stream().await;
        sender.send(create(b"key", b"", 0)).await.unwrap();
        assert!(receive(&mut output).await.created);
        sender
            .send(WatchRequest {
                request_union: Some(RequestUnion::CreateRequest(request)),
            })
            .await
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), output.message())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert!(output.message().await.unwrap().is_none());
    }
    let (sender, mut output) = server.stream().await;
    sender.send(create(b"key", b"", 0)).await.unwrap();
    assert!(receive(&mut output).await.created);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_input_closed() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender.send(create(b"key", b"", 0)).await.unwrap();
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: 0,
            })),
        })
        .await
        .unwrap();
    drop(sender);
    let created = receive(&mut output).await;
    assert!(created.created && !created.canceled);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, created.watch_id);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), output.message())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    server.finish().await;
}

#[tokio::test]
async fn test_watch_ttl_status() {
    let server = Server::start().await;
    let mut status = MaintenanceClient::connect(server.endpoint.clone())
        .await
        .unwrap();
    let response = status.status(StatusRequest {}).await.unwrap().into_inner();
    assert_eq!(response.version, "3.6.5");
    let header = response.header.unwrap();
    assert!(header.revision > 0);
    assert_eq!(header.raft_term, 1);
    assert_eq!(
        (response.leader, response.raft_term, response.raft_index),
        (header.member_id, 1, 0)
    );
    assert_eq!(response.leader, 1);
    let key = b"/registry/pods/ttl-watch";
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", 0)).await.unwrap();
    assert!(receive(&mut output).await.created);
    let lease = server.lessor.grant(5).await.unwrap().0;
    let written = server
        .store
        .cas_txn(leased_put(key, b"expires", 0, lease))
        .await
        .unwrap()
        .revision;
    let put = receive(&mut output).await.events.remove(0);
    assert_eq!(put.kv.as_ref().unwrap().lease, lease);
    let delete = receive(&mut output).await.events.remove(0);
    assert_eq!(
        delete.r#type,
        kubefoundation_proto::mvccpb::event::EventType::Delete as i32
    );
    assert_eq!(delete.prev_kv, put.kv);
    assert!(delete.kv.unwrap().mod_revision > written);
    server.finish().await;
}

async fn wait_head_or_tailer(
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

#[tokio::test]
async fn test_watch_lagged_resync() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            page_bytes: 1,
            metrics_interval_ms: 20,
            ..WatchConfig::default()
        },
    )
    .await;
    let runtime = Arc::clone(&watcher);
    let mut publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });
    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    let key = b"/registry/pods/lagged";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected created")
    };

    let mut expected = Vec::new();
    let mut revision = 0;
    for i in 0..20u8 {
        revision = store
            .cas_txn(put_txn(key, &[i; 64], revision))
            .await
            .unwrap()
            .revision;
        expected.push(revision);
        wait_head_or_tailer(&watcher, revision, &mut publisher).await;
    }

    let mut actual = Vec::new();
    while actual.len() < expected.len() {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event {
                watch_id, events, ..
            } => {
                assert_eq!(watch_id, id);
                for event in events {
                    if let Some(&prev_rev) = actual.last() {
                        assert_eq!(event.prev_kv.as_ref().unwrap().mod_revision, prev_rev);
                    } else {
                        assert!(event.prev_kv.is_none());
                    }
                    actual.push(event.kv.mod_revision);
                }
            }
            StreamMsg::Canceled { .. } => panic!("unexpected cancel on lagged watcher"),
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    assert_eq!(actual, expected);

    let live_rev = store
        .cas_txn(put_txn(key, b"after-resync", revision))
        .await
        .unwrap()
        .revision;
    let StreamMsg::Event {
        watch_id, events, ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected live event after resync");
    };
    assert_eq!(watch_id, id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, live_rev);
    assert_eq!(events[0].prev_kv.as_ref().unwrap().mod_revision, revision);
    publisher.abort();
}

#[tokio::test]
async fn test_watch_lagged_compacted() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            page_bytes: 1,
            metrics_interval_ms: 20,
            ..WatchConfig::default()
        },
    )
    .await;
    let runtime = Arc::clone(&watcher);
    let mut publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });
    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    let key = b"/registry/pods/lagged-compacted";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: false,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected created")
    };

    let mut revision = 0;
    let mut revisions = Vec::new();
    for i in 0..16u8 {
        revision = store
            .cas_txn(put_txn(key, &[i; 64], revision))
            .await
            .unwrap()
            .revision;
        revisions.push(revision);
        wait_head_or_tailer(&watcher, revision, &mut publisher).await;
    }
    let compact_rev = revisions[12];
    store.compact(compact_rev).await.unwrap();

    let compacted = loop {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Canceled {
                watch_id: canceled,
                compact_revision,
                ..
            } => {
                assert_eq!(canceled, id);
                break compact_revision;
            }
            StreamMsg::Event { .. } | StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    };
    assert_eq!(compacted, compact_rev);
    publisher.abort();
}

#[tokio::test]
async fn test_watch_need_prev_kv() {
    let server = Server::start().await;
    let key = b"/registry/pods/prev-kv-opt";
    let r1 = server
        .store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = server
        .store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let head = server.store.current_revision().await.unwrap();
    let no_prev = server
        .store
        .change_page(r2, head, None, false, page_limit())
        .await
        .unwrap();
    assert!(!no_prev.has_prev_kv);
    assert_eq!(no_prev.events.len(), 1);
    assert!(no_prev.events[0].prev_kv.is_none());

    let with_prev = server
        .store
        .change_page(r2, head, None, true, page_limit())
        .await
        .unwrap();
    assert!(with_prev.has_prev_kv);
    assert_eq!(
        with_prev.events[0].prev_kv.as_ref().unwrap().value.as_ref(),
        b"v1"
    );

    let (sender_no_prev, mut out_no_prev) = server.stream().await;
    sender_no_prev
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(key),
                prev_kv: false,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    assert!(receive(&mut out_no_prev).await.created);

    let r3 = server
        .store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;
    let e3 = receive(&mut out_no_prev).await.events.remove(0);
    assert_eq!(e3.kv.as_ref().unwrap().mod_revision, r3);
    assert!(e3.prev_kv.is_none());

    let (sender_prev, mut out_prev) = server.stream().await;
    sender_prev.send(create(key, b"", 0)).await.unwrap();
    assert!(receive(&mut out_prev).await.created);

    let r4 = server
        .store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    let e4_no_prev = receive(&mut out_no_prev).await.events.remove(0);
    assert_eq!(e4_no_prev.kv.as_ref().unwrap().mod_revision, r4);
    assert!(e4_no_prev.prev_kv.is_none());

    let e4_prev = receive(&mut out_prev).await.events.remove(0);
    assert_eq!(e4_prev.kv.as_ref().unwrap().mod_revision, r4);
    assert_eq!(e4_prev.prev_kv.as_ref().unwrap().value.as_ref(), b"v3");
    server.finish().await;
}

#[tokio::test]
async fn test_watch_edge_transitions() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            broadcast_capacity: 2,
            ..WatchConfig::default()
        },
    )
    .await;
    let base_head = watcher.head();
    let key = b"/registry/pods/edge-prev";
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;

    let (control, mut receiver) = watcher.stream_with_capacity(1).split();
    control
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: r2,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: prev_id, ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected created")
    };
    assert!(watcher.needs_prev_kv());

    let no_prev_page = store
        .change_page(base_head + 1, r2, None, false, page_limit())
        .await
        .unwrap();
    assert!(!no_prev_page.has_prev_kv);
    watcher.publish(no_prev_page);

    let StreamMsg::Event {
        watch_id: id,
        events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected downgraded prev_kv event")
    };
    assert_eq!(id, prev_id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, r2);
    assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");

    control
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/edge-future")),
                prev_kv: true,
            },
            start_revision: i64::MAX,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: future_id,
        ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected future created")
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        while watcher.watcher_counts() != (0, 2) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let mut prev_rev = r2;
    let mut lagged_revs = Vec::new();
    for i in 0..10u8 {
        let rev = store
            .cas_txn(put_txn(key, &[i], prev_rev))
            .await
            .unwrap()
            .revision;
        let page = store
            .change_page(prev_rev + 1, rev, None, true, page_limit())
            .await
            .unwrap();
        watcher.publish(page);
        lagged_revs.push(rev);
        prev_rev = rev;
    }

    let mut got = Vec::new();
    while got.len() < lagged_revs.len() {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event {
                watch_id: id,
                events,
                ..
            } => {
                assert_eq!(id, prev_id);
                for event in events {
                    got.push(event.kv.mod_revision);
                }
            }
            StreamMsg::Canceled { .. } => panic!("future or lagged watch unexpectedly canceled"),
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    assert_eq!(got, lagged_revs);

    control.progress().await.unwrap();
    let progress_target = store.current_revision().await.unwrap();
    let empty_page = store
        .change_page(prev_rev + 1, progress_target, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(empty_page);
    let StreamMsg::Progress {
        watch_id: id,
        revision,
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected per-watch progress excluding future watch")
    };
    assert_eq!(id, prev_id);
    assert!(revision >= prev_rev);

    assert!(control.cancel(prev_id).await);
    let StreamMsg::Canceled { watch_id: id, .. } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected prev_id cancel")
    };
    assert_eq!(id, prev_id);
    assert_ne!(future_id, prev_id);
    assert!(watcher.needs_prev_kv());
    assert_eq!(watcher.watcher_counts(), (0, 1));

    drop(control);
    drop(receiver);

    tokio::time::timeout(Duration::from_secs(5), async {
        while watcher.needs_prev_kv() || watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_watch_handoff_behind_local_head() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(&store, stopped, WatchConfig::default()).await;
    let base_head = watcher.head();
    let key = b"/registry/pods/handoff-behind";
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let r3 = store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;

    let (sync_tx, mut sync_rx) = mpsc::channel(8);
    let sync_handle = tokio::spawn(sync_task(
        Arc::clone(&watcher),
        7,
        WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(key)),
            prev_kv: true,
        },
        r1,
        sync_tx,
    ));

    let SyncMsg::TryHandoff {
        watch_id,
        next_rev: next,
        reply,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), sync_rx.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected initial TryHandoff while watcher.head() < r1")
    };
    assert_eq!((watch_id, next), (7, r1));
    assert!(watcher.head() < r1);
    reply.send(Some(r3)).unwrap();

    let mut synced_revs = Vec::new();
    let final_reply = loop {
        match tokio::time::timeout(Duration::from_secs(5), sync_rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            SyncMsg::Page {
                watch_id, events, ..
            } => {
                assert_eq!(watch_id, 7);
                for event in events {
                    if let Some(&prev) = synced_revs.last() {
                        assert_eq!(event.prev_kv.as_ref().unwrap().mod_revision, prev);
                    } else {
                        assert!(event.prev_kv.is_none());
                    }
                    synced_revs.push(event.kv.mod_revision);
                }
            }
            SyncMsg::TryHandoff {
                watch_id,
                next_rev: next,
                reply,
                ..
            } => {
                assert_eq!((watch_id, next), (7, r3 + 1));
                break reply;
            }
            SyncMsg::Compacted { .. } => panic!("unexpected compacted"),
        }
    };
    assert_eq!(synced_revs, vec![r1, r2, r3]);
    final_reply.send(None).unwrap();
    tokio::time::timeout(Duration::from_secs(5), sync_handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let p1 = store
        .change_page(base_head + 1, r1, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p1);

    let (session, mut receiver) = watcher.stream_with_capacity(1).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: r1,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected created")
    };

    let p23 = store
        .change_page(r1 + 1, r3, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p23);

    let mut seen = Vec::new();
    while seen.len() < 3 {
        let StreamMsg::Event {
            watch_id, events, ..
        } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            continue;
        };
        assert_eq!(watch_id, id);
        for event in events {
            seen.push(event.kv.mod_revision);
        }
    }
    assert_eq!(seen, vec![r1, r2, r3]);

    let r4 = store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    let p4 = store
        .change_page(r3 + 1, r4, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p4);
    let StreamMsg::Event { events, .. } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected live r4 event")
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, r4);
    assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v3");
}

#[tokio::test]
async fn test_watch_periodic_progress() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(b"idle"),
                progress_notify: true,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let created = receive(&mut output).await;
    let heartbeat = receive(&mut output).await;
    assert_eq!(heartbeat.watch_id, created.watch_id);
    assert!(heartbeat.events.is_empty());
    assert!(!heartbeat.created && !heartbeat.canceled);
    assert!(heartbeat.header.unwrap().revision >= created.header.unwrap().revision);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_minimal_queue_control() {
    let server = Server::start_with_watch(WatchConfig {
        event_queue: 1,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/minimal-queue";
    let compacted = server
        .store
        .cas_txn(put_txn(key, b"v0", 0))
        .await
        .unwrap()
        .revision;
    server.store.compact(compacted).await.unwrap();
    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", compacted - 1)).await.unwrap();
    let created = receive(&mut output).await;
    assert!(created.created && !created.canceled);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, created.watch_id);
    assert_eq!(canceled.compact_revision, compacted);

    sender.send(create(key, b"", 0)).await.unwrap();
    let live = receive(&mut output).await;
    assert!(live.created);
    let watch_id = live.watch_id;
    let store = Arc::clone(&server.store);
    let writer = tokio::spawn(async move {
        let mut rev = compacted;
        for i in 1..=20u8 {
            rev = store
                .cas_txn(put_txn(key, &[i], rev))
                .await
                .unwrap()
                .revision;
        }
        rev
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    progress(&sender).await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest { watch_id })),
        })
        .await
        .unwrap();
    let mut saw_cancel = false;
    while !saw_cancel {
        let msg = receive(&mut output).await;
        if msg.canceled && msg.watch_id == watch_id {
            saw_cancel = true;
        }
    }
    let last_rev = writer.await.unwrap();
    server
        .store
        .cas_txn(put_txn(key, b"after-cancel", last_rev))
        .await
        .unwrap();
    progress(&sender).await;
    loop {
        let msg = receive(&mut output).await;
        assert!(msg.watch_id != watch_id || msg.events.is_empty());
        if msg.watch_id == -1 && msg.events.is_empty() && !msg.created && !msg.canceled {
            break;
        }
    }
    server.finish().await;
}

#[tokio::test]
async fn test_watch_progress_order() {
    let server = Server::start_with_watch(WatchConfig {
        event_queue: 2,
        metrics_interval_ms: 10,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/progress-order";
    let mut latest = server
        .store
        .cas_txn(put_txn(key, b"init", 0))
        .await
        .unwrap()
        .revision;
    let start_rev = latest + 1;
    for i in 0..8u8 {
        latest = server
            .store
            .cas_txn(put_txn(key, &[i], latest))
            .await
            .unwrap()
            .revision;
    }
    let mut expected = Vec::new();
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let live = receive(&mut output).await;
    assert!(live.created);
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", start_rev))
        .await
        .unwrap();
    let historical = receive(&mut output).await;
    assert!(historical.created);

    let store = Arc::clone(&server.store);
    let writer = tokio::spawn(async move {
        let mut revs = Vec::new();
        for i in 8..40u8 {
            latest = store
                .cas_txn(put_txn(key, &[i], latest))
                .await
                .unwrap()
                .revision;
            revs.push(latest);
        }
        revs
    });
    let progress_sender = sender.clone();
    let requester = tokio::spawn(async move {
        for _ in 0..10 {
            progress(&progress_sender).await;
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    let mut live_revs = Vec::new();
    let mut hist_revs = Vec::new();
    let mut live_progress = 0i64;
    let mut hist_progress = 0i64;
    while live_revs.len() < 32 || hist_revs.len() < 40 {
        let msg = receive(&mut output).await;
        assert!(!msg.canceled);
        let is_progress = msg.events.is_empty() && !msg.created && !msg.canceled;
        if is_progress {
            let rev = msg.header.unwrap().revision;
            if msg.watch_id == -1 || msg.watch_id == live.watch_id {
                live_progress = live_progress.max(rev);
            }
            if msg.watch_id == -1 || msg.watch_id == historical.watch_id {
                hist_progress = hist_progress.max(rev);
            }
            continue;
        }
        for event in msg.events {
            let rev = event.kv.unwrap().mod_revision;
            if msg.watch_id == live.watch_id {
                assert!(rev > live_progress, "{rev} <= {live_progress}");
                live_revs.push(rev);
            } else if msg.watch_id == historical.watch_id {
                assert!(rev > hist_progress, "{rev} <= {hist_progress}");
                hist_revs.push(rev);
            }
        }
    }
    requester.await.unwrap();
    expected.extend(writer.await.unwrap());
    assert_eq!(live_revs, expected);
    assert_eq!(&hist_revs[8..], expected.as_slice());
    server.finish().await;
}

#[tokio::test]
async fn test_watch_future_progress() {
    let server = Server::start().await;
    let future_start = i64::MAX;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/live", b"", 0))
        .await
        .unwrap();
    let live = receive(&mut output).await;
    assert!(live.created);
    sender
        .send(create(b"/registry/pods/future", b"", future_start))
        .await
        .unwrap();
    let future = receive(&mut output).await;
    assert!(future.created);

    progress(&sender).await;
    let reply = receive(&mut output).await;
    assert!(reply.events.is_empty() && !reply.created && !reply.canceled);
    assert_eq!(reply.watch_id, live.watch_id);
    assert!(reply.header.unwrap().revision < future_start - 1);

    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: live.watch_id,
            })),
        })
        .await
        .unwrap();
    let canceled_live = receive(&mut output).await;
    assert!(canceled_live.canceled && canceled_live.watch_id == live.watch_id);

    progress(&sender).await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CancelRequest(WatchCancelRequest {
                watch_id: future.watch_id,
            })),
        })
        .await
        .unwrap();
    let canceled_future = receive(&mut output).await;
    assert!(canceled_future.canceled && canceled_future.watch_id == future.watch_id);

    progress(&sender).await;
    let broadcast = receive(&mut output).await;
    assert!(broadcast.events.is_empty() && !broadcast.created && !broadcast.canceled);
    assert_eq!(broadcast.watch_id, -1);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_idle_progress() {
    let watch = WatchConfig {
        metrics_interval_ms: 10_000,
        ..WatchConfig::default()
    };
    let server = Server::start_with_watch(watch).await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);
    let start_rev = created.header.unwrap().revision;

    tokio::time::sleep(Duration::from_millis(50)).await;
    let reply = tokio::time::timeout(Duration::from_secs(1), async {
        progress(&sender).await;
        receive(&mut output).await
    })
    .await
    .unwrap();
    assert!(reply.events.is_empty() && !reply.created && !reply.canceled);
    assert_eq!(reply.watch_id, -1);
    assert!(reply.header.unwrap().revision > start_rev);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_same_revision_order() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let created = receive(&mut output).await;
    assert!(created.created);

    let ordered: Vec<(&[u8], &[u8])> = vec![
        (b"/registry/pods/ord-z", b"v0"),
        (b"/registry/pods/ord-a", b"v1"),
        (b"/registry/pods/ord-m", b"v2"),
        (b"/registry/pods/ord-b", b"v3"),
    ];
    let rev = write_multi_put(&server.store, &ordered).await;

    let mut received = Vec::new();
    while received.len() < ordered.len() {
        let msg = receive(&mut output).await;
        for event in msg.events {
            let kv = event.kv.unwrap();
            assert_eq!(kv.mod_revision, rev);
            received.push((kv.key.to_vec(), kv.value.to_vec()));
        }
    }
    let expected: Vec<(Vec<u8>, Vec<u8>)> = ordered
        .into_iter()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect();
    assert_eq!(received, expected);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_lease_revoke_batch_events() {
    let server = Server::start().await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    assert!(receive(&mut output).await.created);

    let lease = server.lessor.grant(5).await.unwrap().0;
    let total = 30usize;
    let mut put_values = std::collections::HashMap::new();
    for i in 0..total {
        let key = format!("/registry/pods/batch-watch-{i:02}");
        let val = format!("val-{i:02}");
        server
            .store
            .cas_txn(leased_put(key.as_bytes(), val.as_bytes(), 0, lease))
            .await
            .unwrap();
        put_values.insert(key.into_bytes(), val.into_bytes());
    }

    let mut puts_seen = 0usize;
    while puts_seen < total {
        let msg = receive(&mut output).await;
        for event in msg.events {
            if event.r#type == kubefoundation_proto::mvccpb::event::EventType::Put as i32 {
                puts_seen += 1;
            }
        }
    }

    let mut delete_revs = Vec::new();
    let mut deleted_keys = std::collections::HashMap::new();
    while deleted_keys.len() < total {
        let msg = receive(&mut output).await;
        for event in msg.events {
            assert_eq!(
                event.r#type,
                kubefoundation_proto::mvccpb::event::EventType::Delete as i32
            );
            let kv = event.kv.unwrap();
            let prev = event.prev_kv.unwrap();
            assert_eq!(prev.key, kv.key);
            assert_eq!(prev.value.as_ref(), put_values[kv.key.as_ref()].as_slice());
            delete_revs.push(kv.mod_revision);
            deleted_keys.insert(kv.key.to_vec(), ());
        }
    }
    assert_eq!(deleted_keys.len(), total);
    assert!(delete_revs.windows(2).all(|w| w[0] == w[1]));
    server.finish().await;
}

#[tokio::test]
async fn test_watch_barrier_recovery_and_stall_sweep() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            publish_stall_ms: 40,
            ..WatchConfig::default()
        },
    )
    .await;
    let (session, mut receiver) = watcher.stream_with_capacity(16).split();
    let key = b"/registry/pods/barrier-recover";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: id,
        revision,
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected created")
    };

    let slow_guard = store.commit_tracker().register_inflight(revision + 1);
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let runtime = Arc::clone(&watcher);
    let publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });

    let StreamMsg::Event { events, .. } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected stalled sweep to publish r1");
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, r1);
    assert_eq!(events[0].kv.value.as_ref(), b"v1");

    let tx = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    let mut mtxn = store.new_txn(&tx);
    assert!(matches!(
        store
            .prepare_cas(&mut mtxn, &put_txn(key, b"v2-unknown", r1))
            .await
            .unwrap(),
        crate::fdb::WriteStep::Commit(_)
    ));
    drop(mtxn);
    tx.commit().await.unwrap();

    drop(slow_guard);

    let StreamMsg::Event {
        watch_id: ev_id,
        events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected barrier sweep to publish v2-unknown");
    };
    assert_eq!(ev_id, id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.value.as_ref(), b"v2-unknown");
    assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
    assert!(store.commit_tracker().dirty_reason().is_none());
    publisher.abort();
}

#[tokio::test]
async fn test_watch_value_cache_and_compact_split() {
    let server = Server::start_with_watch(WatchConfig {
        publish_batch_ms: 30,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/cache-compact-split";
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(b"/registry/pods/", b"/registry/pods0", 0))
        .await
        .unwrap();
    let live_created = receive(&mut output).await;
    assert!(live_created.created);

    let r1 = server
        .store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = server
        .store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let r3 = server
        .store
        .cas_txn(crate::command::CasTxn {
            key: Bytes::from_static(key),
            compare: crate::command::Compare::Mod(r2),
            then: crate::command::Mutation::Delete,
            get_on_failure: false,
        })
        .await
        .unwrap()
        .revision;
    let r4 = server
        .store
        .cas_txn(put_txn(key, b"v4", 0))
        .await
        .unwrap()
        .revision;

    let mut seen = Vec::new();
    while seen.len() < 4 {
        let msg = receive(&mut output).await;
        for ev in msg.events {
            seen.push(ev);
        }
    }
    assert_eq!(seen[0].kv.as_ref().unwrap().mod_revision, r1);
    assert!(seen[0].prev_kv.is_none());
    assert_eq!(seen[1].kv.as_ref().unwrap().mod_revision, r2);
    assert_eq!(seen[1].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
    assert_eq!(seen[2].kv.as_ref().unwrap().mod_revision, r3);
    assert_eq!(
        seen[2].r#type,
        kubefoundation_proto::mvccpb::event::EventType::Delete as i32
    );
    assert_eq!(seen[2].prev_kv.as_ref().unwrap().value.as_ref(), b"v2");
    assert_eq!(seen[3].kv.as_ref().unwrap().mod_revision, r4);
    assert!(seen[3].prev_kv.is_none());

    sender.send(create(key, b"", r2)).await.unwrap();
    let recent_created = receive(&mut output).await;
    assert!(recent_created.created);
    let mut replayed = Vec::new();
    while replayed.len() < 3 {
        let msg = receive(&mut output).await;
        if msg.watch_id == recent_created.watch_id {
            replayed.extend(msg.events);
        }
    }
    assert_eq!(replayed[0].kv.as_ref().unwrap().mod_revision, r2);
    assert_eq!(replayed[1].kv.as_ref().unwrap().mod_revision, r3);
    assert_eq!(replayed[2].kv.as_ref().unwrap().mod_revision, r4);

    sender
        .send(create(key, b"", r4 + 1_000_000_000_000))
        .await
        .unwrap();
    let future_created = receive(&mut output).await;
    assert!(future_created.created);
    progress(&sender).await;
    let mut progress_msgs = Vec::new();
    loop {
        let msg = receive(&mut output).await;
        if msg.events.is_empty() && !msg.created && !msg.canceled {
            assert_ne!(msg.watch_id, -1);
            progress_msgs.push(msg.watch_id);
            if progress_msgs.len() >= 2 {
                break;
            }
        }
    }
    assert!(progress_msgs.contains(&live_created.watch_id));
    assert!(progress_msgs.contains(&recent_created.watch_id));
    assert!(!progress_msgs.contains(&future_created.watch_id));

    server.store.compact(r3).await.unwrap();
    sender.send(create(key, b"", r1)).await.unwrap();
    let expired_created = receive(&mut output).await;
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, expired_created.watch_id);
    assert_eq!(canceled.compact_revision, r3);
    server.finish().await;
}

#[tokio::test]
async fn test_revoke_page_byte_budget_and_sync_scan() {
    let cluster = random_cluster();
    let watch = WatchConfig {
        page_bytes: 8192,
        sync_bucket_page: 4,
        ..WatchConfig::default()
    };
    let backend = bootstrap_backend_with_watch(fdb(), cluster, watch)
        .await
        .unwrap();
    let server = Server::from_backend(backend).await;

    let lease = server.lessor.grant(30).await.unwrap().0;
    let expiry_ms = super::lease_record(&server.store, lease)
        .await
        .unwrap()
        .expire_at_ms;
    let payload = vec![b'z'; 4096];
    for i in 0..5usize {
        let key = format!("/registry/pods/revoke-budget-{i}");
        server
            .store
            .cas_txn(leased_put(key.as_bytes(), &payload, 0, lease))
            .await
            .unwrap();
    }
    let mut handle = ExpiredLease::for_test(lease, expiry_ms);
    assert_eq!(
        server
            .store
            .revoke_lease_step(&mut handle, 1000, watch.page_bytes)
            .await
            .unwrap(),
        crate::mvcc::RevokeStep::Continue
    );
    assert_eq!(
        server
            .store
            .revoke_lease_step(&mut handle, 1000, watch.page_bytes)
            .await
            .unwrap(),
        crate::mvcc::RevokeStep::Continue
    );
    while server
        .store
        .revoke_lease_step(&mut handle, 1000, watch.page_bytes)
        .await
        .unwrap()
        == RevokeStep::Continue
    {}
    let remaining = server.store.range(pods_query(true, 0)).await.unwrap();
    assert_eq!(remaining.count, 0);

    let target_key = b"/registry/pods/sync-target";
    let start_rev = server.store.current_revision().await.unwrap() + 1;
    for i in 0..24usize {
        let noise = format!("/registry/configmaps/noise-{i:02}");
        server
            .store
            .cas_txn(put_txn(noise.as_bytes(), b"n", 0))
            .await
            .unwrap();
    }
    let hit_rev = server
        .store
        .cas_txn(put_txn(target_key, b"hit", 0))
        .await
        .unwrap()
        .revision;

    let page = server
        .store
        .sync_change_page(
            start_rev,
            hit_rev,
            &KeySpan::Point(Bytes::from_static(target_key)),
            false,
            ChangePageLimit {
                page_bytes: 1024 * 1024,
                bucket_page: 4,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].kv.mod_revision, hit_rev);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_publisher_compact_split_and_idempotent_done() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(&store, stopped, WatchConfig::default()).await;

    let (expired_session, mut expired_rx) = watcher.stream_with_capacity(8).split();
    let key = b"/registry/pods/split-key";
    expired_session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = expired_rx.recv().await.unwrap().unwrap();

    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let r3 = store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;

    let (live_session, mut live_rx) = watcher.stream_with_capacity(8).split();
    live_session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: r2,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: live_id, ..
    } = live_rx.recv().await.unwrap().unwrap()
    else {
        panic!("expected live created")
    };

    store.compact(r2).await.unwrap();

    let runtime = Arc::clone(&watcher);
    let publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });

    let StreamMsg::Canceled {
        compact_revision, ..
    } = tokio::time::timeout(Duration::from_secs(5), expired_rx.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected expired watcher canceled at compact_revision")
    };
    assert_eq!(compact_revision, r2);

    let mut received = Vec::new();
    while received.len() < 2 {
        if let StreamMsg::Event {
            watch_id: id,
            events,
            ..
        } = tokio::time::timeout(Duration::from_secs(5), live_rx.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            assert_eq!(id, live_id);
            received.extend(events);
        }
    }
    assert_eq!(received[0].kv.mod_revision, r2);
    assert_eq!(received[1].kv.mod_revision, r3);
    assert_eq!(received[1].prev_kv.as_ref().unwrap().value.as_ref(), b"v2");

    let attempt1_guard = store.commit_tracker().register_inflight(r3 + 1);
    let unknown_put = store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    drop(attempt1_guard);
    assert_eq!(
        store.commit_tracker().dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );
    let _ = store
        .cas_txn(put_txn(key, b"never", 999_999))
        .await
        .unwrap();

    let mut saw_v4 = false;
    while !saw_v4 {
        if let StreamMsg::Event { events, .. } =
            tokio::time::timeout(Duration::from_secs(5), live_rx.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
            && events.iter().any(|ev| ev.kv.mod_revision == unknown_put)
        {
            saw_v4 = true;
        }
    }
    publisher.abort();
}

#[tokio::test]
async fn test_watch_sync_no_duplicate_across_bucket_frontier() {
    let store = new_store().await;
    let bucket_keys = super::keys_in_bucket("/registry/pods/dedup", 0, 129);
    let target = bucket_keys[127].as_slice();
    let start_rev = store.current_revision().await.unwrap() + 1;
    let mut target_rev = 0;
    let mut end_rev = 0;
    for (idx, key) in bucket_keys.iter().enumerate() {
        let rev = store.cas_txn(put_txn(key, b"v", 0)).await.unwrap().revision;
        if idx == 127 {
            target_rev = rev;
        }
        end_rev = rev;
    }

    let page = store
        .sync_change_page(
            start_rev,
            end_rev,
            &KeySpan::Point(Bytes::copy_from_slice(target)),
            false,
            ChangePageLimit {
                page_bytes: 1024 * 1024,
                bucket_page: 128,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].kv.mod_revision, target_rev);
}

async fn bootstrap_unstarted(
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

async fn drain_events_until_progress(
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

struct LagRecorderState {
    lags: std::sync::Mutex<Vec<(std::time::Instant, f64)>>,
    hydrate_ops: std::sync::atomic::AtomicU64,
    recent_hits: std::sync::atomic::AtomicU64,
    lagged_resyncs: std::sync::atomic::AtomicU64,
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

struct LagRecorder(Arc<LagRecorderState>);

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

#[tokio::test]
async fn test_decoupled_start_r_and_start_zero_causal_visibility() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig::default()).await;
    let prefix = KeySpan::From(Bytes::from_static(b"/registry/pods/causal/"));

    let r1 = store
        .cas_txn(put_txn(b"/registry/pods/causal/k1", b"v1", 0))
        .await
        .unwrap()
        .revision;
    assert!(watcher.head() < r1);

    let (s_from_r1, mut s_from_r1_rx) = watcher.stream_with_capacity(8).split();
    s_from_r1
        .create(WatchCreate {
            filter: WatchFilter {
                keys: prefix.clone(),
                prev_kv: true,
            },
            start_revision: r1,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { .. } = s_from_r1_rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created for s_from_r1");
    };

    let r2 = store
        .cas_txn(put_txn(b"/registry/pods/causal/k2", b"v2", 0))
        .await
        .unwrap()
        .revision;

    let (s_zero, mut s_zero_rx) = watcher.stream_with_capacity(8).split();
    s_zero
        .create(WatchCreate {
            filter: WatchFilter {
                keys: prefix,
                prev_kv: false,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        revision: created_rev,
        ..
    } = s_zero_rx.recv().await.unwrap().unwrap()
    else {
        panic!("expected Created for s_zero");
    };
    assert!(created_rev >= r2);

    let r3 = store
        .cas_txn(put_txn(b"/registry/pods/causal/k3", b"v3", 0))
        .await
        .unwrap()
        .revision;

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let r1_events = drain_events_until_progress(&s_from_r1, &mut s_from_r1_rx, r3, false).await;
    let zero_events = drain_events_until_progress(&s_zero, &mut s_zero_rx, r3, false).await;

    assert_eq!(
        r1_events
            .into_iter()
            .map(|e| e.kv.mod_revision)
            .collect::<Vec<_>>(),
        vec![r1, r2, r3]
    );
    let zero_seen: Vec<i64> = zero_events.into_iter().map(|e| e.kv.mod_revision).collect();
    assert_eq!(zero_seen, vec![r3]);
    assert!(zero_seen.iter().all(|&rev| rev > created_rev));
    publisher.abort();
}

#[test]
fn test_decoupled_recent_prev_kv_downgrade_and_miss_resync() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
        hydrate_ops: std::sync::atomic::AtomicU64::new(0),
        recent_hits: std::sync::atomic::AtomicU64::new(0),
        lagged_resyncs: std::sync::atomic::AtomicU64::new(0),
    });
    let recorder = LagRecorder(Arc::clone(&state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (_, store, _, watcher, stop_tx) = bootstrap_unstarted(WatchConfig {
                broadcast_capacity: 2,
                page_bytes: 1,
                recent_max_pages: 3,
                metrics_interval_ms: 20,
                ..WatchConfig::default()
            })
            .await;
            let key = b"/registry/pods/decoupled-recent";

            let (s_no_prev, mut s_no_prev_rx) = watcher.stream_with_capacity(8).split();
            s_no_prev
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: false,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_no_prev_rx.recv().await.unwrap().unwrap();

            let r1 = store
                .cas_txn(put_txn(key, b"v1", 0))
                .await
                .unwrap()
                .revision;
            let r2 = store
                .cas_txn(put_txn(key, b"v2", r1))
                .await
                .unwrap()
                .revision;
            let r3 = store
                .cas_txn(put_txn(key, b"v3", r2))
                .await
                .unwrap()
                .revision;

            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
            let initial_no_prev =
                drain_events_until_progress(&s_no_prev, &mut s_no_prev_rx, r3, false).await;
            assert_eq!(
                initial_no_prev
                    .into_iter()
                    .map(|e| e.kv.mod_revision)
                    .collect::<Vec<_>>(),
                vec![r1, r2, r3]
            );

            let (s_recent_hit, mut s_recent_hit_rx) = watcher.stream_with_capacity(8).split();
            s_recent_hit
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: false,
                    },
                    start_revision: r2,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_recent_hit_rx.recv().await.unwrap().unwrap();

            let (s_downgrade, mut s_downgrade_rx) = watcher.stream_with_capacity(8).split();
            s_downgrade
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: true,
                    },
                    start_revision: r2,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_downgrade_rx.recv().await.unwrap().unwrap();

            let (s_miss, mut s_miss_rx) = watcher.stream_with_capacity(8).split();
            s_miss
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: true,
                    },
                    start_revision: r1,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_miss_rx.recv().await.unwrap().unwrap();

            let r4 = store
                .cas_txn(put_txn(key, b"v4", r3))
                .await
                .unwrap()
                .revision;

            let hit_events =
                drain_events_until_progress(&s_recent_hit, &mut s_recent_hit_rx, r4, false).await;
            assert_eq!(hit_events.len(), 3);
            assert!(
                state.recent_hits.load(std::sync::atomic::Ordering::Relaxed) >= 1,
                "expected recent buffer hit"
            );

            let downgraded =
                drain_events_until_progress(&s_downgrade, &mut s_downgrade_rx, r4, false).await;
            assert_eq!(
                downgraded
                    .iter()
                    .map(|e| (
                        e.kv.mod_revision,
                        e.prev_kv.as_ref().map(|p| p.value.to_vec())
                    ))
                    .collect::<Vec<_>>(),
                vec![
                    (r2, Some(b"v1".to_vec())),
                    (r3, Some(b"v2".to_vec())),
                    (r4, Some(b"v3".to_vec())),
                ]
            );

            let missed = drain_events_until_progress(&s_miss, &mut s_miss_rx, r4, false).await;
            assert_eq!(
                missed
                    .iter()
                    .map(|e| (
                        e.kv.mod_revision,
                        e.prev_kv.as_ref().map(|p| p.value.to_vec())
                    ))
                    .collect::<Vec<_>>(),
                vec![
                    (r1, None),
                    (r2, Some(b"v1".to_vec())),
                    (r3, Some(b"v2".to_vec())),
                    (r4, Some(b"v3".to_vec())),
                ]
            );

            drop((s_no_prev, s_no_prev_rx));
            drop((s_recent_hit, s_recent_hit_rx));
            drop((s_downgrade, s_downgrade_rx));
            drop((s_miss, s_miss_rx));
            state
                .lagged_resyncs
                .store(0, std::sync::atomic::Ordering::Relaxed);

            let (s_lag_prev, mut s_lag_prev_rx) = watcher.stream_with_capacity(1).split();
            s_lag_prev
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key)),
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_lag_prev_rx.recv().await.unwrap().unwrap();

            let mut prev_rev = r4;
            let mut tail_revs = Vec::new();
            for i in 5..15usize {
                let val = format!("v{i}");
                prev_rev = store
                    .cas_txn(put_txn(key, val.as_bytes(), prev_rev))
                    .await
                    .unwrap()
                    .revision;
                tail_revs.push((prev_rev, format!("v{}", i - 1).into_bytes()));
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let r_last = prev_rev;
            tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(r_last))
                .await
                .unwrap();

            let lagged =
                drain_events_until_progress(&s_lag_prev, &mut s_lag_prev_rx, r_last, false).await;
            let expected_tail: Vec<(i64, Option<Vec<u8>>)> = tail_revs
                .iter()
                .map(|(rev, prev)| (*rev, Some(prev.clone())))
                .collect();
            assert_eq!(
                lagged
                    .iter()
                    .map(|e| (
                        e.kv.mod_revision,
                        e.prev_kv.as_ref().map(|p| p.value.to_vec())
                    ))
                    .collect::<Vec<_>>(),
                expected_tail
            );
            assert!(
                state
                    .lagged_resyncs
                    .load(std::sync::atomic::Ordering::Relaxed)
                    >= 1,
                "expected s_lag_prev Lagged resync"
            );

            let _ = stop_tx.send(true);
            let _ = publisher.await;
        });
    });
}

#[tokio::test]
async fn test_decoupled_mixed_and_future_progress_while_lagging() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig::default()).await;
    let r1 = store
        .cas_txn(put_txn(b"/registry/pods/future-lag/k1", b"v1", 0))
        .await
        .unwrap()
        .revision;
    assert!(watcher.head() < r1);

    let future_start = i64::MAX;
    let (session, mut receiver) = watcher.stream_with_capacity(8).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/future-lag/live")),
                prev_kv: false,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: live_id, ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected Created for live");
    };

    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/future-lag/fut")),
                prev_kv: false,
            },
            start_revision: future_start,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created {
        watch_id: future_id,
        ..
    } = receiver.recv().await.unwrap().unwrap()
    else {
        panic!("expected Created for future");
    };

    session.progress().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(40), receiver.recv())
            .await
            .is_err()
    );

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let (pid, prev) = loop {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Progress {
                watch_id: id,
                revision,
            } => break (id, revision),
            StreamMsg::Event { .. } => {}
            StreamMsg::Created { .. } | StreamMsg::Canceled { .. } => {
                panic!("unexpected stream msg")
            }
        }
    };
    assert_eq!(pid, live_id);
    assert!(prev >= r1 && prev < future_start - 1);

    assert!(session.cancel(live_id).await);
    let StreamMsg::Canceled { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected cancel live");
    };
    assert_eq!(id, live_id);

    session.progress().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(60), receiver.recv())
            .await
            .is_err()
    );

    assert!(session.cancel(future_id).await);
    let StreamMsg::Canceled { watch_id: id, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected cancel future");
    };
    assert_eq!(id, future_id);
    publisher.abort();
}

#[test]
fn test_decoupled_snapshot_loop_draining_lag_and_zero_after_drain() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
        hydrate_ops: std::sync::atomic::AtomicU64::new(0),
        recent_hits: std::sync::atomic::AtomicU64::new(0),
        lagged_resyncs: std::sync::atomic::AtomicU64::new(0),
    });
    let recorder = LagRecorder(Arc::clone(&state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let cluster_id = random_cluster();
            let seed_store = super::shared_store(cluster_id).await;
            let mut revs = Vec::with_capacity(400);
            for i in 0..400usize {
                let key = format!("/registry/pods/lag-hydrate-{i:03}");
                let r1 = seed_store
                    .cas_txn(put_txn(key.as_bytes(), b"v1", 0))
                    .await
                    .unwrap()
                    .revision;
                revs.push((key, r1));
            }
            step_down_store(&seed_store).await.unwrap();
            drop(seed_store);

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
            let watch_cfg = WatchConfig {
                prev_kv_cache_bytes: 0,
                metrics_interval_ms: 1,
                publish_batch_ms: 0,
                page_bytes: 1024,
                publish_buffer_bytes: 16 * 1024 * 1024,
                ..WatchConfig::default()
            };
            let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
            let commit_tracker = Arc::new(crate::commit::CommitTracker::new(
                initial_head,
                watch_cfg.publish_buffer_bytes,
            ));
            let store = Arc::new(Mvcc::open_leader(
                cluster,
                Arc::clone(&leadership.fence),
                crate::config::MvccConfig::default(),
                Arc::clone(&commit_tracker),
                compact,
            ));
            let watcher = Arc::new(Watcher::new(
                Arc::clone(&store),
                commit_tracker,
                initial_head,
                stop_rx,
                watch_cfg,
            ));

            let (session, mut receiver) = watcher.stream_with_capacity(64).split();
            session
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::From(Bytes::from_static(b"/registry/pods/lag-hydrate-")),
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = receiver.recv().await.unwrap().unwrap();

            let mut last_rev = 0;
            for (key, r1) in revs {
                last_rev = store
                    .cas_txn(put_txn(key.as_bytes(), b"v2", r1))
                    .await
                    .unwrap()
                    .revision;
            }
            tokio::time::sleep(Duration::from_millis(6)).await;

            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
            let mut seen = Vec::new();
            let mut draining_cutoff = None;
            while seen.len() < 400 {
                match tokio::time::timeout(Duration::from_secs(15), receiver.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                {
                    StreamMsg::Event { events, .. } => {
                        for ev in events {
                            assert_eq!(ev.prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
                            seen.push(ev.kv.mod_revision);
                        }
                        if seen.len() < 400 {
                            draining_cutoff = Some(std::time::Instant::now());
                        }
                    }
                    StreamMsg::Progress { .. } => {
                        panic!("unexpected empty progress ahead of batches")
                    }
                    StreamMsg::Created { .. } | StreamMsg::Canceled { .. } => {
                        panic!("unexpected stream msg")
                    }
                }
            }
            let tail = drain_events_until_progress(&session, &mut receiver, last_rev, false).await;
            assert!(tail.is_empty());
            assert!(seen.windows(2).all(|w| w[0] < w[1]));
            assert_eq!(*seen.last().unwrap(), last_rev);

            let mut zero_seen = false;
            for _ in 0..100 {
                if state.lags.lock().unwrap().last().copied().map(|(_, v)| v) == Some(0.0) {
                    zero_seen = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let _ = stop_tx.send(true);
            let _ = publisher.await;

            let cutoff = draining_cutoff.unwrap();
            let lags = state.lags.lock().unwrap();
            let during_drain: Vec<f64> = lags
                .iter()
                .filter(|(ts, v)| *ts <= cutoff && *v > 0.0)
                .map(|(_, v)| *v)
                .collect();
            assert!(
                during_drain.len() >= 2,
                "expected multiple positive lags during draining hydration: {lags:?}"
            );
            assert!(zero_seen, "expected zero buffer lag after drain: {lags:?}");
            assert_eq!(
                state.hydrate_ops.load(std::sync::atomic::Ordering::Relaxed),
                0,
                "expected cas_txn inline prev_kv to avoid watch_hydrate ops"
            );
        });
    });
}

#[tokio::test]
async fn test_decoupled_buffer_offload_and_late_complete() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig {
        publish_buffer_bytes: 512,
        page_bytes: 1024 * 1024,
        publish_stall_ms: 40,
        metrics_interval_ms: 20,
        ..WatchConfig::default()
    })
    .await;

    let (session, mut receiver) = watcher.stream_with_capacity(32).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/offload/")),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = receiver.recv().await.unwrap().unwrap();

    let payload = vec![b'x'; 256];
    let late_key = b"/registry/pods/offload/late";
    let base = store.current_revision().await.unwrap();
    let late_guard = store.commit_tracker().register_inflight(base + 1);
    let late_txn = put_txn(late_key, b"late-val", 0);
    let rev_late = match store
        .cluster
        .db
        .write_stamped(
            crate::metrics::TxOp::TxnCas,
            crate::fdb::WritePolicy::AtMostOnce,
            crate::fdb::TxBudget::Op,
            &(&store, &late_txn),
            |tx, &(mvcc, txn)| {
                Box::pin(async move {
                    let mut mtxn = mvcc.new_txn(tx);
                    mvcc.prepare_cas(&mut mtxn, txn).await
                })
            },
        )
        .await
        .unwrap()
    {
        crate::fdb::StampedWrite::Committed { commit, .. } => {
            store.cluster.codec.to_revision(commit)
        }
        crate::fdb::StampedWrite::Done(_) => panic!("unexpected Done for late write"),
    };
    let late_batch = crate::commit::CommitBatch::for_test(
        rev_late,
        tokio::time::Instant::now(),
        0,
        vec![crate::commit::PendingEvent {
            event: crate::command::Event {
                kind: EventType::Put,
                kv: crate::command::KeyValue {
                    key: Bytes::from_static(late_key),
                    create_revision: rev_late,
                    mod_revision: rev_late,
                    version: 1,
                    value: Bytes::from_static(b"late-val"),
                    lease: 0,
                },
                prev_kv: None,
            },
            prev: None,
        }],
    );

    let mut expected = vec![rev_late];
    for i in 0..8usize {
        let key = format!("/registry/pods/offload/k{i}");
        let rev = tokio::time::timeout(
            Duration::from_secs(2),
            store.cas_txn(put_txn(key.as_bytes(), &payload, 0)),
        )
        .await
        .unwrap()
        .unwrap()
        .revision;
        expected.push(rev);
    }
    assert!(watcher.head() < rev_late);
    assert_eq!(
        store.commit_tracker().dirty_reason(),
        Some(crate::commit::DirtyReason::BufferOffload)
    );

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let mut received = Vec::new();
    while received.len() < expected.len() {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { events, .. } => {
                received.extend(events.into_iter().map(|e| e.kv.mod_revision));
            }
            StreamMsg::Canceled { .. } => panic!("unexpected false Compacted"),
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    assert_eq!(received, expected);

    late_guard.complete(rev_late, late_batch);
    let r_tail = store
        .cas_txn(put_txn(b"/registry/pods/offload/tail", b"tail", 0))
        .await
        .unwrap()
        .revision;
    let tail_events = drain_events_until_progress(&session, &mut receiver, r_tail, false).await;
    assert_eq!(
        tail_events
            .into_iter()
            .map(|e| e.kv.mod_revision)
            .collect::<Vec<_>>(),
        vec![r_tail]
    );
    assert_eq!(store.commit_tracker().metrics_snapshot().0, 0);
    publisher.abort();
}

#[test]
fn test_decoupled_compact_and_reclaim_during_hydration() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
        hydrate_ops: std::sync::atomic::AtomicU64::new(0),
        recent_hits: std::sync::atomic::AtomicU64::new(0),
        lagged_resyncs: std::sync::atomic::AtomicU64::new(0),
    });
    let recorder = LagRecorder(Arc::clone(&state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let cluster_id = random_cluster();
            let seed_store = super::shared_store(cluster_id).await;
            let k_compacted = b"/registry/pods/compact-hydrate-old";
            let k_kept = b"/registry/pods/compact-hydrate-kept";
            let k_interleave = b"/registry/pods/compact-hydrate-interleave";

            let r_old_seed = seed_store
                .cas_txn(put_txn(k_compacted, b"old-v0", 0))
                .await
                .unwrap()
                .revision;
            let r_k1 = seed_store
                .cas_txn(put_txn(k_kept, b"v1", 0))
                .await
                .unwrap()
                .revision;
            let r_k2 = seed_store
                .cas_txn(put_txn(k_kept, b"v2", r_k1))
                .await
                .unwrap()
                .revision;
            let r_int1 = seed_store
                .cas_txn(put_txn(k_interleave, b"int-v1", 0))
                .await
                .unwrap()
                .revision;
            step_down_store(&seed_store).await.unwrap();
            drop(seed_store);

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
            let watch_cfg = WatchConfig {
                prev_kv_cache_bytes: 0,
                publish_batch_ms: 0,
                ..WatchConfig::default()
            };
            let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
            let commit_tracker = Arc::new(crate::commit::CommitTracker::new(
                initial_head,
                watch_cfg.publish_buffer_bytes,
            ));
            let store = Arc::new(Mvcc::open_leader(
                cluster,
                Arc::clone(&leadership.fence),
                crate::config::MvccConfig::default(),
                Arc::clone(&commit_tracker),
                compact,
            ));
            let watcher = Arc::new(Watcher::new(
                Arc::clone(&store),
                commit_tracker,
                initial_head,
                stop_rx,
                watch_cfg,
            ));

            let (s_expired, mut s_expired_rx) = watcher.stream_with_capacity(8).split();
            s_expired
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(k_compacted)),
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_expired_rx.recv().await.unwrap().unwrap();

            let r_mid = store
                .cas_txn(put_txn(k_compacted, b"old-v1", r_old_seed))
                .await
                .unwrap()
                .revision;
            let r_int2 = store
                .cas_txn(put_txn(k_interleave, b"int-v2", r_int1))
                .await
                .unwrap()
                .revision;
            let r3 = store
                .cas_txn(put_txn(k_kept, b"v3", r_k2))
                .await
                .unwrap()
                .revision;

            let (s_live, mut s_live_rx) = watcher.stream_with_capacity(8).split();
            s_live
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(k_kept)),
                        prev_kv: true,
                    },
                    start_revision: r3,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = s_live_rx.recv().await.unwrap().unwrap();

            let tx_snap = store
                .cluster
                .db
                .tx(crate::metrics::TxOp::WatchHydrate)
                .unwrap();
            let _ = tx_snap.get_read_version().await.unwrap();

            store.compact(r3).await.unwrap();
            assert!(r_mid < r3 && r_int2 < r3);
            for bucket in 0..store.change_buckets() {
                let mut cursor = None;
                while let Some(next) = store
                    .reclaim_step(bucket as i64, cursor.as_deref(), r3)
                    .await
                    .unwrap()
                {
                    cursor = Some(next);
                }
            }
            await_reclaimed(&store, r3).await;

            let snap_before = store
                .read_missing_watch_values_for_test(
                    &tx_snap,
                    &[crate::command::PrevValueRef {
                        key: Bytes::from_static(k_interleave),
                        value_revision: r_int1,
                        required_at_revision: r_int2,
                    }],
                )
                .await
                .unwrap();
            assert_eq!(snap_before.0, 0);
            assert_eq!(snap_before.1[0].as_ref().unwrap().value.as_ref(), b"int-v1");
            drop(tx_snap);

            let snap_resolved = store
                .resolve_watch_values(&[crate::command::PrevValueRef {
                    key: Bytes::from_static(k_interleave),
                    value_revision: r_int1,
                    required_at_revision: r_int2,
                }])
                .await
                .unwrap();
            assert_eq!(snap_resolved, (r3, vec![None]));
            let err_after_compact = store
                .resolve_watch_values(&[crate::command::PrevValueRef {
                    key: Bytes::from_static(k_interleave),
                    value_revision: r_int1,
                    required_at_revision: r3,
                }])
                .await
                .unwrap_err();
            assert!(matches!(err_after_compact, crate::Error::DataLoss(_)));

            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
            let canceled_rev = loop {
                match tokio::time::timeout(Duration::from_secs(5), s_expired_rx.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                {
                    StreamMsg::Canceled {
                        compact_revision, ..
                    } => break compact_revision,
                    StreamMsg::Event { .. } => {
                        panic!("expired watch must not receive compacted event")
                    }
                    StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
                }
            };
            assert_eq!(canceled_rev, r3);

            let live_events = drain_events_until_progress(&s_live, &mut s_live_rx, r3, false).await;
            assert_eq!(live_events.len(), 1);
            assert_eq!(live_events[0].kv.mod_revision, r3);
            assert_eq!(live_events[0].kv.value.as_ref(), b"v3");
            assert_eq!(
                live_events[0].prev_kv.as_ref().unwrap().value.as_ref(),
                b"v2"
            );
            assert!(
                state.hydrate_ops.load(std::sync::atomic::Ordering::Relaxed) > 0,
                "expected watch_hydrate FDB miss read"
            );

            let _ = stop_tx.send(true);
            let _ = publisher.await;
        });
    });
}

#[tokio::test]
async fn test_conflict_barrier_commit_order_fencing() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig::default()).await;
    let prefix = KeySpan::From(Bytes::from_static(b"/registry/pods/barrier-full/"));
    let key_before = b"/registry/pods/barrier-full/before";
    let key_after = b"/registry/pods/barrier-full/after";
    let key_post = b"/registry/pods/barrier-full/post";

    let (session, mut receiver) = watcher.stream_with_capacity(16).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: prefix,
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { revision: base, .. } = receiver.recv().await.unwrap().unwrap() else {
        panic!("expected Created");
    };

    let tx_before = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    let mut mtxn_before = store.new_txn(&tx_before);
    assert!(matches!(
        store
            .prepare_cas(
                &mut mtxn_before,
                &put_txn(key_before, b"committed-first", 0)
            )
            .await
            .unwrap(),
        crate::fdb::WriteStep::Commit(_)
    ));
    drop(mtxn_before);
    tx_before.commit().await.unwrap();

    let tx_after = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    let mut mtxn_after = store.new_txn(&tx_after);
    assert!(matches!(
        store
            .prepare_cas(&mut mtxn_after, &put_txn(key_after, b"stale-after", 0))
            .await
            .unwrap(),
        crate::fdb::WriteStep::Commit(_)
    ));
    drop(mtxn_after);

    let g_unknown = store.commit_tracker().register_inflight(base + 1);
    drop(g_unknown);
    assert_eq!(
        store.commit_tracker().dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let first = loop {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { events, .. } => break events,
            StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
            StreamMsg::Canceled { .. } => panic!("unexpected cancel"),
        }
    };
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].kv.key.as_ref(), key_before);

    let late_err = tx_after.commit().await.unwrap_err();
    assert!(late_err.is_retryable_not_committed());

    let r_post = store
        .cas_txn(put_txn(key_post, b"after-barrier", 0))
        .await
        .unwrap()
        .revision;
    let tail = drain_events_until_progress(&session, &mut receiver, r_post, false).await;
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].kv.key.as_ref(), key_post);
    assert_eq!(tail[0].kv.mod_revision, r_post);
    assert!(store.commit_tracker().dirty_reason().is_none());
    publisher.abort();
}

#[tokio::test]
async fn test_decoupled_same_revision_multi_events_pagination() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig {
        page_bytes: 1,
        sync_bucket_page: 2,
        recent_max_pages: 0,
        recent_bytes: 0,
        broadcast_capacity: 4,
        ..WatchConfig::default()
    })
    .await;
    let same_bucket = super::keys_in_bucket("/registry/pods/multi-page/b0-", 0, 8);
    let items: Vec<(&[u8], &[u8])> = same_bucket
        .iter()
        .enumerate()
        .map(|(i, k)| {
            (
                k.as_slice(),
                if i % 2 == 0 {
                    b"v0".as_slice()
                } else {
                    b"v1".as_slice()
                },
            )
        })
        .collect();
    let r_multi = write_multi_put(&store, &items).await;
    let r_next = store
        .cas_txn(put_txn(b"/registry/pods/multi-page/next", b"v8", 0))
        .await
        .unwrap()
        .revision;

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(r_next))
        .await
        .unwrap();

    let (session, mut receiver) = watcher.stream_with_capacity(8).split();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/multi-page/")),
                prev_kv: false,
            },
            start_revision: r_multi,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = receiver.recv().await.unwrap().unwrap();

    let r_live = store
        .cas_txn(put_txn(b"/registry/pods/multi-page/live", b"v9", 0))
        .await
        .unwrap()
        .revision;
    let events = drain_events_until_progress(&session, &mut receiver, r_live, false).await;
    let seen: Vec<(i64, Vec<u8>)> = events
        .into_iter()
        .map(|e| (e.kv.mod_revision, e.kv.key.to_vec()))
        .collect();
    let mut expected: Vec<(i64, Vec<u8>)> = items
        .into_iter()
        .map(|(k, _)| (r_multi, k.to_vec()))
        .collect();
    expected.push((r_next, b"/registry/pods/multi-page/next".to_vec()));
    expected.push((r_live, b"/registry/pods/multi-page/live".to_vec()));
    assert_eq!(seen, expected);
    publisher.abort();
}

#[tokio::test]
async fn test_decoupled_failover_resume_after_unpublished_commit() {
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
    let header_ctx = crate::service::HeaderCtx::new(cluster_id, leadership.fence.epoch());
    let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
    let watch = WatchConfig::default();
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
    let watcher = Arc::new(Watcher::new(
        Arc::clone(&mvcc),
        commit_tracker,
        initial_head,
        stop_rx,
        watch,
    ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async {
        let accepted = listener.accept().await.map(|(stream, _)| stream);
        Some((accepted, listener))
    });
    let (srv_stop_tx, srv_stop_rx) = oneshot::channel::<()>();
    let old_server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(WatchServer::new(crate::WatchService::new(
                Arc::clone(&watcher),
                header_ctx,
            )))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = srv_stop_rx.await;
            }),
    );

    let mut old_client = WatchClient::connect(endpoint).await.unwrap();
    let (old_tx, old_rx) = mpsc::channel(8);
    let old_input =
        futures::stream::unfold(old_rx, |mut rx| async { rx.recv().await.map(|m| (m, rx)) });
    let mut old_req = Request::new(old_input);
    old_req
        .metadata_mut()
        .insert("hasleader", "true".parse().unwrap());
    let mut old_out = old_client.watch(old_req).await.unwrap().into_inner();
    old_tx
        .send(create(
            b"/registry/pods/failover/",
            b"/registry/pods/failover0",
            0,
        ))
        .await
        .unwrap();
    let old_created = receive(&mut old_out).await;
    assert!(old_created.created);
    let confirmed_rev = old_created.header.unwrap().revision;

    let r1 = mvcc
        .cas_txn(put_txn(b"/registry/pods/failover/k1", b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = mvcc
        .cas_txn(put_txn(b"/registry/pods/failover/k2", b"v2", 0))
        .await
        .unwrap()
        .revision;
    assert!(watcher.head() < r1);

    let _ = stop_tx.send(true);
    let _ = srv_stop_tx.send(());
    drop(old_tx);
    tokio::time::timeout(Duration::from_secs(5), old_server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), old_out.message())
        .await
        .unwrap()
    {
        Ok(None) => {}
        Err(status) if status.code() == Code::Unavailable => {}
        other => panic!("unexpected old stream outcome on shutdown: {other:?}"),
    }
    step_down_store(&mvcc).await.unwrap();

    let new_backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    let server = Server::from_backend(new_backend).await;
    let (sender, mut output) = server.stream().await;
    sender
        .send(create(
            b"/registry/pods/failover/",
            b"/registry/pods/failover0",
            confirmed_rev + 1,
        ))
        .await
        .unwrap();
    assert!(receive(&mut output).await.created);

    let r3 = server
        .store
        .cas_txn(put_txn(b"/registry/pods/failover/k3", b"v3", 0))
        .await
        .unwrap()
        .revision;
    progress(&sender).await;

    let mut seen = Vec::new();
    loop {
        let msg = receive(&mut output).await;
        let is_empty_progress = msg.events.is_empty()
            && !msg.created
            && !msg.canceled
            && msg.header.as_ref().is_some_and(|h| h.revision >= r3);
        for ev in msg.events {
            let kv = ev.kv.unwrap();
            seen.push((kv.mod_revision, kv.key.to_vec(), kv.value.to_vec()));
        }
        if is_empty_progress {
            break;
        }
    }
    assert_eq!(
        seen,
        vec![
            (r1, b"/registry/pods/failover/k1".to_vec(), b"v1".to_vec()),
            (r2, b"/registry/pods/failover/k2".to_vec(), b"v2".to_vec()),
            (r3, b"/registry/pods/failover/k3".to_vec(), b"v3".to_vec()),
        ]
    );
    server.finish().await;
}

#[tokio::test]
async fn test_watch_session_backpressure_sync_error_and_drop_cleanup() {
    let store = Arc::new(new_store().await);
    let (_stop, stopped) = watch::channel(false);
    let watcher = new_watcher(
        &store,
        stopped,
        WatchConfig {
            page_bytes: 1,
            recent_max_pages: 0,
            recent_bytes: 0,
            ..WatchConfig::default()
        },
    )
    .await;
    let base_head = watcher.head();
    let key = b"/registry/pods/session-ownership";
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let r3 = store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;
    let r4 = store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    let page = store
        .change_page(base_head + 1, r4, None, false, page_limit())
        .await
        .unwrap();
    watcher.publish(page);

    let (drop_ctrl, mut drop_rx) = watcher.stream_with_capacity(1).split();
    assert!(
        drop_ctrl
            .create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Point(Bytes::from_static(key)),
                    prev_kv: false,
                },
                start_revision: r1,
                progress_notify: false,
            })
            .await
            .unwrap()
    );
    let StreamMsg::Created { .. } = drop_rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created");
    };
    assert_eq!(watcher.active_sessions(), 1);
    drop(drop_rx);
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.active_sessions() != 0 || watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!drop_ctrl.cancel(0).await);

    let corrupt_commit = store.cluster.codec.versionstamp(r3);
    let (corrupt_key, _) = store.cluster.layout.change_bucket_range(
        crate::layout::change_bucket(key),
        corrupt_commit,
        corrupt_commit,
    );
    let tx = store.cluster.db.tx(crate::metrics::TxOp::TxnCas).unwrap();
    tx.set(&corrupt_key, b"bad");
    tx.commit().await.unwrap();

    let (err_ctrl, mut err_rx) = watcher.stream_with_capacity(1).split();
    assert!(
        err_ctrl
            .create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Point(Bytes::from_static(key)),
                    prev_kv: false,
                },
                start_revision: r1,
                progress_notify: false,
            })
            .await
            .unwrap()
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.active_sessions() != 0 || watcher.watcher_counts() != (0, 0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!err_ctrl.cancel(0).await);

    let mut saw_error = false;
    for _ in 0..4 {
        match tokio::time::timeout(Duration::from_secs(2), err_rx.recv())
            .await
            .unwrap()
        {
            Ok(Some(_)) => {}
            Ok(None) => panic!("expected DataLoss error instead of clean close"),
            Err(crate::Error::DataLoss { .. }) => {
                saw_error = true;
                break;
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert!(saw_error);
}

#[test]
fn test_watch_lag_recent_mixed_filters_and_counters() {
    let state = Arc::new(LagRecorderState {
        lags: std::sync::Mutex::new(Vec::new()),
        hydrate_ops: std::sync::atomic::AtomicU64::new(0),
        recent_hits: std::sync::atomic::AtomicU64::new(0),
        lagged_resyncs: std::sync::atomic::AtomicU64::new(0),
    });
    let recorder = LagRecorder(Arc::clone(&state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (_, store, _, watcher, stop_tx) = bootstrap_unstarted(WatchConfig {
                broadcast_capacity: 2,
                page_bytes: 1,
                recent_max_pages: 64,
                recent_bytes: 16 * 1024 * 1024,
                publish_batch_ms: 0,
                ..WatchConfig::default()
            })
            .await;
            let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));

            let key_a = b"/registry/pods/lag-a/item";
            let key_b = b"/registry/pods/lag-b/item";
            let (ctrl, mut rx) = watcher.stream_with_capacity(1).split();
            ctrl.create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Range {
                        start: Bytes::from_static(b"/registry/pods/lag-a/"),
                        end: Bytes::from_static(b"/registry/pods/lag-a0"),
                    },
                    prev_kv: true,
                },
                start_revision: 0,
                progress_notify: false,
            })
            .await
            .unwrap();
            let StreamMsg::Created { watch_id: id_a, .. } = rx.recv().await.unwrap().unwrap()
            else {
                panic!("expected Created for id_a");
            };
            ctrl.create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Range {
                        start: Bytes::from_static(b"/registry/pods/lag-b/"),
                        end: Bytes::from_static(b"/registry/pods/lag-b0"),
                    },
                    prev_kv: false,
                },
                start_revision: 0,
                progress_notify: false,
            })
            .await
            .unwrap();
            let StreamMsg::Created { watch_id: id_b, .. } = rx.recv().await.unwrap().unwrap()
            else {
                panic!("expected Created for id_b");
            };
            ctrl.create(WatchCreate {
                filter: WatchFilter {
                    keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/lag-f/item")),
                    prev_kv: false,
                },
                start_revision: i64::MAX,
                progress_notify: false,
            })
            .await
            .unwrap();
            let StreamMsg::Created {
                watch_id: id_future,
                ..
            } = rx.recv().await.unwrap().unwrap()
            else {
                panic!("expected Created for id_future");
            };

            let mut rev_a = 0;
            let mut rev_b = 0;
            let mut next_idx = 0usize;
            for round in 0..2usize {
                let mut expected_a: Vec<(i64, Option<Vec<u8>>)> = Vec::new();
                let mut expected_b: Vec<i64> = Vec::new();
                let hits_before = state.recent_hits.load(std::sync::atomic::Ordering::Relaxed);
                for _ in 0..6usize {
                    let prev_a_val =
                        (next_idx > 0).then(|| format!("a{}", next_idx - 1).into_bytes());
                    let val_a = format!("a{next_idx}");
                    rev_a = store
                        .cas_txn(put_txn(key_a, val_a.as_bytes(), rev_a))
                        .await
                        .unwrap()
                        .revision;
                    expected_a.push((rev_a, prev_a_val));
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
                        .await
                        .unwrap();

                    let val_b = format!("b{next_idx}");
                    rev_b = store
                        .cas_txn(put_txn(key_b, val_b.as_bytes(), rev_b))
                        .await
                        .unwrap()
                        .revision;
                    expected_b.push(rev_b);
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_b))
                        .await
                        .unwrap();
                    next_idx += 1;
                }

                let mut got_a: Vec<(i64, Option<Vec<u8>>)> = Vec::new();
                let mut got_b: Vec<i64> = Vec::new();
                let mut prog_a: Option<i64> = None;
                let mut prog_b: Option<i64> = None;

                if round == 0 {
                    for _ in 0..2 {
                        let StreamMsg::Event {
                            watch_id, events, ..
                        } = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                            .await
                            .unwrap()
                            .unwrap()
                            .unwrap()
                        else {
                            panic!("expected pre-lag event");
                        };
                        for ev in events {
                            if watch_id == id_a {
                                assert!(ev.kv.key.starts_with(b"/registry/pods/lag-a/"));
                                got_a.push((
                                    ev.kv.mod_revision,
                                    ev.prev_kv.as_ref().map(|p| p.value.to_vec()),
                                ));
                            } else {
                                assert_eq!(watch_id, id_b);
                                assert!(ev.kv.key.starts_with(b"/registry/pods/lag-b/"));
                                assert!(ev.prev_kv.is_none());
                                got_b.push(ev.kv.mod_revision);
                            }
                        }
                    }
                    tokio::time::timeout(Duration::from_secs(2), async {
                        while state.recent_hits.load(std::sync::atomic::Ordering::Relaxed)
                            <= hits_before
                        {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .unwrap();

                    let prev_a_val = Some(format!("a{}", next_idx - 1).into_bytes());
                    let val_a = format!("a{next_idx}");
                    rev_a = store
                        .cas_txn(put_txn(key_a, val_a.as_bytes(), rev_a))
                        .await
                        .unwrap()
                        .revision;
                    expected_a.push((rev_a, prev_a_val));
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
                        .await
                        .unwrap();

                    let val_b = format!("b{next_idx}");
                    rev_b = store
                        .cas_txn(put_txn(key_b, val_b.as_bytes(), rev_b))
                        .await
                        .unwrap()
                        .revision;
                    expected_b.push(rev_b);
                    tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_b))
                        .await
                        .unwrap();
                    next_idx += 1;
                }

                ctrl.progress().await.unwrap();
                while prog_a.is_none_or(|r| r < rev_b) || prog_b.is_none_or(|r| r < rev_b) {
                    match tokio::time::timeout(Duration::from_secs(5), rx.recv())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap()
                    {
                        StreamMsg::Event {
                            watch_id, events, ..
                        } => {
                            assert_ne!(watch_id, id_future);
                            for ev in events {
                                if watch_id == id_a {
                                    assert!(prog_a.is_none_or(|p| ev.kv.mod_revision > p));
                                    assert!(ev.kv.key.starts_with(b"/registry/pods/lag-a/"));
                                    got_a.push((
                                        ev.kv.mod_revision,
                                        ev.prev_kv.as_ref().map(|p| p.value.to_vec()),
                                    ));
                                } else {
                                    assert_eq!(watch_id, id_b);
                                    assert!(prog_b.is_none_or(|p| ev.kv.mod_revision > p));
                                    assert!(ev.kv.key.starts_with(b"/registry/pods/lag-b/"));
                                    assert!(ev.prev_kv.is_none());
                                    got_b.push(ev.kv.mod_revision);
                                }
                            }
                        }
                        StreamMsg::Progress { watch_id, revision } => {
                            assert_ne!(watch_id, id_future);
                            if watch_id == id_a {
                                prog_a = Some(prog_a.map_or(revision, |p| p.max(revision)));
                                let covered: Vec<_> = expected_a
                                    .iter()
                                    .filter(|(r, _)| *r <= revision)
                                    .cloned()
                                    .collect();
                                assert_eq!(got_a, covered);
                            } else if watch_id == id_b {
                                prog_b = Some(prog_b.map_or(revision, |p| p.max(revision)));
                                let covered: Vec<_> = expected_b
                                    .iter()
                                    .copied()
                                    .filter(|r| *r <= revision)
                                    .collect();
                                assert_eq!(got_b, covered);
                            }
                        }
                        StreamMsg::Canceled { .. } => panic!("unexpected Canceled"),
                        StreamMsg::Created { .. } => {}
                    }
                }
                assert_eq!(got_a, expected_a);
                assert_eq!(got_b, expected_b);
                assert!(state.recent_hits.load(std::sync::atomic::Ordering::Relaxed) > hits_before);
                assert_eq!(watcher.watcher_counts(), (0, 3));
                assert_eq!(watcher.prev_kv_watchers(), 1);
            }

            assert!(state.recent_hits.load(std::sync::atomic::Ordering::Relaxed) >= 2);
            assert_eq!(
                state
                    .lagged_resyncs
                    .load(std::sync::atomic::Ordering::Relaxed),
                0
            );
            drop((ctrl, rx));
            tokio::time::timeout(Duration::from_secs(2), async {
                while watcher.active_sessions() != 0
                    || watcher.watcher_counts() != (0, 0)
                    || watcher.prev_kv_watchers() != 0
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert!(!watcher.needs_prev_kv());

            let (abort_ctrl, mut abort_rx) = watcher.stream_with_capacity(1).split();
            abort_ctrl
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key_a)),
                        prev_kv: true,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = abort_rx.recv().await.unwrap().unwrap();
            abort_ctrl
                .create(WatchCreate {
                    filter: WatchFilter {
                        keys: KeySpan::Point(Bytes::from_static(key_b)),
                        prev_kv: false,
                    },
                    start_revision: 0,
                    progress_notify: false,
                })
                .await
                .unwrap();
            let _ = abort_rx.recv().await.unwrap().unwrap();
            assert_eq!(watcher.watcher_counts(), (0, 2));
            assert_eq!(watcher.prev_kv_watchers(), 1);
            assert!(watcher.needs_prev_kv());

            let hits_before_abort = state.recent_hits.load(std::sync::atomic::Ordering::Relaxed);
            for i in 0..10usize {
                rev_a = store
                    .cas_txn(put_txn(key_a, format!("abort-a-{i}").as_bytes(), rev_a))
                    .await
                    .unwrap()
                    .revision;
                tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
                    .await
                    .unwrap();
            }
            let _ = abort_rx.recv().await.unwrap().unwrap();
            let _ = abort_rx.recv().await.unwrap().unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while state.recent_hits.load(std::sync::atomic::Ordering::Relaxed)
                    <= hits_before_abort
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(watcher.watcher_counts(), (0, 2));
            assert_eq!(watcher.prev_kv_watchers(), 1);
            drop((abort_ctrl, abort_rx));
            tokio::time::timeout(Duration::from_secs(2), async {
                while watcher.active_sessions() != 0
                    || watcher.watcher_counts() != (0, 0)
                    || watcher.prev_kv_watchers() != 0
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert!(!watcher.needs_prev_kv());

            let _ = stop_tx.send(true);
            let _ = publisher.await;
        });
    });
}

#[tokio::test]
async fn test_watch_lag_compacted_single_cancel_and_abort() {
    let (_, store, _, watcher, stop_tx) = bootstrap_unstarted(WatchConfig {
        broadcast_capacity: 2,
        page_bytes: 1,
        recent_max_pages: 64,
        recent_bytes: 16 * 1024 * 1024,
        publish_batch_ms: 0,
        ..WatchConfig::default()
    })
    .await;
    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let key_a = b"/registry/pods/lag-cmp-a";
    let key_b = b"/registry/pods/lag-cmp-b";

    let (ctrl, mut rx) = watcher.stream_with_capacity(1).split();
    ctrl.create(WatchCreate {
        filter: WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(key_a)),
            prev_kv: true,
        },
        start_revision: 0,
        progress_notify: false,
    })
    .await
    .unwrap();
    let StreamMsg::Created { watch_id: id_a, .. } = rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created for id_a");
    };
    ctrl.create(WatchCreate {
        filter: WatchFilter {
            keys: KeySpan::Point(Bytes::from_static(key_b)),
            prev_kv: true,
        },
        start_revision: 0,
        progress_notify: false,
    })
    .await
    .unwrap();
    let StreamMsg::Created { watch_id: id_b, .. } = rx.recv().await.unwrap().unwrap() else {
        panic!("expected Created for id_b");
    };

    let mut rev_a = 0;
    let mut rev_b = 0;
    let mut revs = Vec::new();
    for i in 0..10usize {
        rev_a = store
            .cas_txn(put_txn(key_a, format!("a{i}").as_bytes(), rev_a))
            .await
            .unwrap()
            .revision;
        revs.push(rev_a);
        tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
            .await
            .unwrap();
        rev_b = store
            .cas_txn(put_txn(key_b, format!("b{i}").as_bytes(), rev_b))
            .await
            .unwrap()
            .revision;
        revs.push(rev_b);
        tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_b))
            .await
            .unwrap();
    }
    let compact_rev = revs[14];
    store.compact(compact_rev).await.unwrap();

    ctrl.progress().await.unwrap();
    let mut canceled = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Canceled {
                watch_id,
                compact_revision,
                ..
            } => {
                assert_eq!(compact_revision, compact_rev);
                canceled.push(watch_id);
            }
            StreamMsg::Progress { watch_id: -1, .. } => break,
            StreamMsg::Event { .. } | StreamMsg::Created { .. } | StreamMsg::Progress { .. } => {}
        }
    }
    canceled.sort_unstable();
    assert_eq!(canceled, vec![id_a, id_b]);
    assert_eq!(watcher.watcher_counts(), (0, 0));
    assert_eq!(watcher.prev_kv_watchers(), 0);
    assert!(!watcher.needs_prev_kv());
    drop((ctrl, rx));

    let (abort_ctrl, mut abort_rx) = watcher.stream_with_capacity(1).split();
    abort_ctrl
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key_a)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    abort_ctrl
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(key_b)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    let mut revs2 = Vec::new();
    for i in 10..20usize {
        rev_a = store
            .cas_txn(put_txn(key_a, format!("a{i}").as_bytes(), rev_a))
            .await
            .unwrap()
            .revision;
        revs2.push(rev_a);
        tokio::time::timeout(Duration::from_secs(5), watcher.wait_head(rev_a))
            .await
            .unwrap();
    }
    store.compact(revs2[7]).await.unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    let _ = abort_rx.recv().await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.watcher_counts() != (0, 0) || watcher.prev_kv_watchers() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    drop((abort_ctrl, abort_rx));
    tokio::time::timeout(Duration::from_secs(2), async {
        while watcher.active_sessions() != 0
            || watcher.watcher_counts() != (0, 0)
            || watcher.prev_kv_watchers() != 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(!watcher.needs_prev_kv());

    let _ = stop_tx.send(true);
    let _ = publisher.await;
}

#[tokio::test]
async fn test_watch_single_queue_half_close_and_terminal_error() {
    let server = Server::start_with_watch(WatchConfig {
        event_queue: 1,
        recent_max_pages: 0,
        recent_bytes: 0,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/single-queue";
    let r1 = server
        .store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = server
        .store
        .cas_txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    server.store.compact(r2).await.unwrap();

    let (sender, mut output) = server.stream().await;
    sender.send(create(key, b"", r1)).await.unwrap();
    drop(sender);
    let created = receive(&mut output).await;
    assert!(created.created && !created.canceled);
    let canceled = receive(&mut output).await;
    assert!(canceled.canceled);
    assert_eq!(canceled.watch_id, created.watch_id);
    assert_eq!(canceled.compact_revision, r2);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), output.message())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );

    let r3 = server
        .store
        .cas_txn(put_txn(key, b"v3", r2))
        .await
        .unwrap()
        .revision;
    let (probe_tx, mut probe_out) = server.stream().await;
    progress(&probe_tx).await;
    loop {
        let msg = receive(&mut probe_out).await;
        if msg.header.unwrap().revision >= r3 {
            break;
        }
    }
    drop((probe_tx, probe_out));

    let corrupt_commit = server.store.cluster.codec.versionstamp(r3);
    let (corrupt_key, _) = server.store.cluster.layout.change_bucket_range(
        crate::layout::change_bucket(key),
        corrupt_commit,
        corrupt_commit,
    );
    let tx = server
        .store
        .cluster
        .db
        .tx(crate::metrics::TxOp::TxnCas)
        .unwrap();
    tx.set(&corrupt_key, b"corrupt");
    tx.commit().await.unwrap();

    let (sender2, mut output2) = server.stream().await;
    sender2.send(create(key, b"", r2)).await.unwrap();
    let mut saw_data_loss = false;
    for _ in 0..4 {
        match tokio::time::timeout(Duration::from_secs(5), output2.message())
            .await
            .unwrap()
        {
            Ok(Some(_)) => {}
            Ok(None) => panic!("expected DataLoss status on corrupted sync"),
            Err(status) => {
                assert_eq!(status.code(), Code::DataLoss);
                saw_data_loss = true;
                break;
            }
        }
    }
    assert!(saw_data_loss);
    drop(sender2);
    server.finish().await;
}

#[tokio::test]
async fn test_watch_periodic_progress_mixed_ready_and_future() {
    let server = Server::start_with_watch(WatchConfig {
        progress_interval_ms: 100,
        ..WatchConfig::default()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    let (sender, mut output) = server.stream().await;
    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(b"/registry/pods/ready"),
                start_revision: 1,
                progress_notify: true,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let created_a = receive(&mut output).await;
    assert!(created_a.created);
    let rev_a = created_a.header.unwrap().revision;
    let future_start = rev_a + (200_000i64 << 16);

    sender
        .send(WatchRequest {
            request_union: Some(RequestUnion::CreateRequest(WatchCreateRequest {
                key: Bytes::from_static(b"/registry/pods/future"),
                start_revision: future_start,
                progress_notify: true,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let mut saw_a = false;
    let mut saw_b = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let created_b = loop {
        let msg = tokio::time::timeout_at(deadline, output.message())
            .await
            .expect("waiting for future watch creation timed out")
            .unwrap()
            .unwrap();
        if msg.created {
            break msg;
        }
        assert!(msg.events.is_empty() && !msg.canceled);
        assert_eq!(msg.watch_id, created_a.watch_id);
        saw_a = true;
    };

    while !(saw_a && saw_b) {
        let msg = tokio::time::timeout_at(deadline, output.message())
            .await
            .expect("mixed ready and future periodic progress timed out")
            .unwrap()
            .unwrap();
        if msg.events.is_empty() && !msg.created && !msg.canceled {
            let rev = msg.header.unwrap().revision;
            if msg.watch_id == created_a.watch_id {
                saw_a = true;
            } else if msg.watch_id == created_b.watch_id {
                assert!(rev.saturating_add(1) >= future_start);
                saw_b = true;
            }
        }
    }

    progress(&sender).await;
    let explicit = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let msg = output.message().await.unwrap().unwrap();
            if msg.events.is_empty() && !msg.created && !msg.canceled && msg.watch_id == -1 {
                return msg;
            }
        }
    })
    .await
    .unwrap();
    assert!(explicit.header.unwrap().revision >= future_start - 1);

    drop(sender);
    server.finish().await;
}
