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
    bootstrap_backend, bootstrap_backend_with_watch, fdb, leased_put, new_store, pods_query,
    put_txn, random_cluster, write_multi_put,
};
use crate::Backend;
use crate::apply::Applier;
use crate::command::{EventType, KeyFilter, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::mvcc::{Mvcc, WatchPageLimit, now_ms};
use crate::watcher::{StreamMsg, SyncMsg, Watcher, sync_task};

fn page_limit() -> WatchPageLimit {
    let cfg = WatchConfig::default();
    WatchPageLimit {
        page_bytes: cfg.page_bytes,
        bucket_page: cfg.bucket_page,
    }
}

struct Server {
    backend: Option<Backend>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
    stop: Option<oneshot::Sender<()>>,
    store: Arc<Mvcc>,
    applier: Arc<Applier>,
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
        let applier = Arc::clone(&backend.applier);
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
            applier,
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
    let hot = KeyFilter::Point(Bytes::from_static(b"/registry/pods/hot"));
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
    let lease = server.applier.grant(5).await.unwrap().0;
    let written = server
        .applier
        .txn(leased_put(key, b"expires", 0, lease))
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
    let watcher = Arc::new(
        Watcher::new(
            Arc::clone(&store),
            stopped,
            WatchConfig {
                broadcast_capacity: 2,
                page_bytes: 1,
                poll_interval_ms: 20,
                ..WatchConfig::default()
            },
        )
        .await
        .unwrap(),
    );
    let runtime = Arc::clone(&watcher);
    let mut publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });
    let mut session = watcher.session(1);
    let key = b"/registry/pods/lagged";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { id, .. } = session.recv().await.unwrap() else {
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
        match tokio::time::timeout(Duration::from_secs(5), session.recv())
            .await
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event {
                id: watch_id,
                events,
                ..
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
        id: watch_id,
        events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), session.recv())
        .await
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
    let watcher = Arc::new(
        Watcher::new(
            Arc::clone(&store),
            stopped,
            WatchConfig {
                broadcast_capacity: 2,
                page_bytes: 1,
                poll_interval_ms: 20,
                ..WatchConfig::default()
            },
        )
        .await
        .unwrap(),
    );
    let runtime = Arc::clone(&watcher);
    let mut publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });
    let mut session = watcher.session(1);
    let key = b"/registry/pods/lagged-compacted";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(key)),
                prev_kv: false,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { id, .. } = session.recv().await.unwrap() else {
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
        match tokio::time::timeout(Duration::from_secs(5), session.recv())
            .await
            .unwrap()
            .unwrap()
        {
            StreamMsg::Canceled {
                id: canceled,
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
    let watcher = Arc::new(
        Watcher::new(
            Arc::clone(&store),
            stopped,
            WatchConfig {
                broadcast_capacity: 2,
                ..WatchConfig::default()
            },
        )
        .await
        .unwrap(),
    );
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

    let mut session = watcher.session(1);
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: r2,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { id: prev_id, .. } = session.recv().await.unwrap() else {
        panic!("expected created")
    };
    assert!(watcher.needs_prev_kv());

    let no_prev_page = store
        .change_page(base_head + 1, r2, None, false, page_limit())
        .await
        .unwrap();
    assert!(!no_prev_page.has_prev_kv);
    watcher.publish(no_prev_page);

    let StreamMsg::Event { id, events, .. } =
        tokio::time::timeout(Duration::from_secs(5), session.recv())
            .await
            .unwrap()
            .unwrap()
    else {
        panic!("expected downgraded prev_kv event")
    };
    assert_eq!(id, prev_id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.mod_revision, r2);
    assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");

    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(b"/registry/pods/edge-future")),
                prev_kv: true,
            },
            start_revision: i64::MAX,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { id: future_id, .. } = session.recv().await.unwrap() else {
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
        match tokio::time::timeout(Duration::from_secs(5), session.recv())
            .await
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { id, events, .. } => {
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

    let (control, mut receiver) = session.split();
    control.progress().await.unwrap();
    let progress_target = store.current_revision().await.unwrap();
    let empty_page = store
        .change_page(prev_rev + 1, progress_target, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(empty_page);
    let StreamMsg::Progress { id, revision } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected per-watch progress excluding future watch")
    };
    assert_eq!(id, prev_id);
    assert!(revision >= prev_rev);

    control.cancel(prev_id).await.unwrap();
    let StreamMsg::Canceled { id, .. } =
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
    let watcher = Arc::new(
        Watcher::new(Arc::clone(&store), stopped, WatchConfig::default())
            .await
            .unwrap(),
    );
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
        0,
        7,
        WatchFilter {
            keys: KeyFilter::Point(Bytes::from_static(key)),
            prev_kv: true,
        },
        false,
        r1,
        sync_tx,
    ));

    let SyncMsg::TryHandoff {
        watch_id,
        next,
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
                next,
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
        .unwrap();

    let p1 = store
        .change_page(base_head + 1, r1, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p1);

    let mut session = watcher.session(1);
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: r1,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { id, .. } = session.recv().await.unwrap() else {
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
            id: watch_id,
            events,
            ..
        } = tokio::time::timeout(Duration::from_secs(5), session.recv())
            .await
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
        tokio::time::timeout(Duration::from_secs(5), session.recv())
            .await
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
        output_queue: 1,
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
        output_queue: 2,
        poll_interval_ms: 10,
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
        poll_interval_ms: 10_000,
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

    let lease = server.applier.grant(5).await.unwrap().0;
    let total = 30usize;
    let mut put_values = std::collections::HashMap::new();
    for i in 0..total {
        let key = format!("/registry/pods/batch-watch-{i:02}");
        let val = format!("val-{i:02}");
        server
            .applier
            .txn(leased_put(key.as_bytes(), val.as_bytes(), 0, lease))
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
    let watcher = Arc::new(
        Watcher::new(
            Arc::clone(&store),
            stopped,
            WatchConfig {
                publish_barrier_ms: 40,
                ..WatchConfig::default()
            },
        )
        .await
        .unwrap(),
    );
    let mut session = watcher.session(16);
    let key = b"/registry/pods/barrier-recover";
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { id, revision } = session.recv().await.unwrap() else {
        panic!("expected created")
    };

    let mut slow_guard = store.commit_status().register_inflight(revision + 1);
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let runtime = Arc::clone(&watcher);
    let publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });

    let StreamMsg::Event { events, .. } =
        tokio::time::timeout(Duration::from_secs(5), session.recv())
            .await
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
        super::Plan::Commit(_)
    ));
    drop(mtxn);
    tx.commit().await.unwrap();

    slow_guard.set_in_commit(true);
    drop(slow_guard);

    let StreamMsg::Event {
        id: ev_id, events, ..
    } = tokio::time::timeout(Duration::from_secs(5), session.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected barrier sweep to publish v2-unknown");
    };
    assert_eq!(ev_id, id);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kv.value.as_ref(), b"v2-unknown");
    assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
    assert!(store.commit_status().dirty_kind().is_none());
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
        .applier
        .txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;
    let r2 = server
        .applier
        .txn(put_txn(key, b"v2", r1))
        .await
        .unwrap()
        .revision;
    let r3 = server
        .applier
        .txn(crate::command::CasTxn {
            key: Bytes::from_static(key),
            compare: crate::command::Compare::Mod(r2),
            then: crate::command::Mutation::Delete,
            get_on_failure: false,
        })
        .await
        .unwrap()
        .revision;
    let r4 = server
        .applier
        .txn(put_txn(key, b"v4", 0))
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

    let lease = server.applier.grant(30).await.unwrap().0;
    let payload = vec![b'z'; 4096];
    for i in 0..5usize {
        let key = format!("/registry/pods/revoke-budget-{i}");
        server
            .applier
            .txn(leased_put(key.as_bytes(), &payload, 0, lease))
            .await
            .unwrap();
    }
    assert_eq!(
        server.store.revoke_page(lease, 1000).await.unwrap(),
        crate::mvcc::RevokeStep::Continue
    );
    while server.store.revoke_page(lease, 1000).await.unwrap() == crate::mvcc::RevokeStep::Continue
    {
    }
    let remaining = server.applier.range(pods_query(true, 0)).await.unwrap();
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
            &KeyFilter::Point(Bytes::from_static(target_key)),
            false,
            WatchPageLimit {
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
    let watcher = Arc::new(
        Watcher::new(Arc::clone(&store), stopped, WatchConfig::default())
            .await
            .unwrap(),
    );

    let mut expired_session = watcher.session(8);
    let key = b"/registry/pods/split-key";
    expired_session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = expired_session.recv().await.unwrap();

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

    let mut live_session = watcher.session(8);
    live_session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeyFilter::Point(Bytes::from_static(key)),
                prev_kv: true,
            },
            start_revision: r2,
            progress_notify: false,
        })
        .await
        .unwrap();
    let StreamMsg::Created { id: live_id, .. } = live_session.recv().await.unwrap() else {
        panic!("expected live created")
    };

    store.compact(r2).await.unwrap();

    let runtime = Arc::clone(&watcher);
    let publisher = tokio::spawn(async move { crate::watcher::run_publisher(runtime).await });

    let StreamMsg::Canceled {
        compact_revision, ..
    } = tokio::time::timeout(Duration::from_secs(5), expired_session.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected expired watcher canceled at compact_revision")
    };
    assert_eq!(compact_revision, r2);

    let mut received = Vec::new();
    while received.len() < 2 {
        if let StreamMsg::Event { id, events, .. } =
            tokio::time::timeout(Duration::from_secs(5), live_session.recv())
                .await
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

    let mut attempt1_guard = store.commit_status().register_inflight(r3 + 1);
    let unknown_put = store
        .cas_txn(put_txn(key, b"v4", r3))
        .await
        .unwrap()
        .revision;
    attempt1_guard.set_in_commit(true);
    drop(attempt1_guard);
    assert_eq!(
        store.commit_status().dirty_kind(),
        Some(crate::mvcc::DirtyKind::NeedBarrier)
    );
    let _ = store
        .cas_txn(put_txn(key, b"never", 999_999))
        .await
        .unwrap();

    let mut saw_v4 = false;
    while !saw_v4 {
        if let StreamMsg::Event { events, .. } =
            tokio::time::timeout(Duration::from_secs(5), live_session.recv())
                .await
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
            &KeyFilter::Point(Bytes::copy_from_slice(target)),
            false,
            WatchPageLimit {
                page_bytes: 1024 * 1024,
                bucket_page: 128,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].kv.mod_revision, target_rev);
}
