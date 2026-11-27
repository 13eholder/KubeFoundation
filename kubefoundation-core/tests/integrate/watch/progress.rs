use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubefoundation_proto::etcdserverpb::watch_request::RequestUnion;
use kubefoundation_proto::etcdserverpb::{WatchCancelRequest, WatchCreateRequest, WatchRequest};

use super::super::put_txn;
use super::*;
use crate::command::{KeySpan, WatchCreate, WatchFilter};
use crate::config::WatchConfig;
use crate::watcher::StreamMsg;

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
async fn test_watch_lag_progress() {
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

#[tokio::test]
async fn test_watch_periodic_progress_mixed() {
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

#[tokio::test]
async fn test_watch_manual_progress_stream() {
    let (_, store, _, watcher, _stop_tx) = bootstrap_unstarted(WatchConfig {
        page_bytes: 1,
        recent_max_pages: 0,
        recent_bytes: 0,
        ..WatchConfig::default()
    })
    .await;
    let key = b"/registry/pods/manual-no-starve";
    let r1 = store
        .cas_txn(put_txn(key, b"v1", 0))
        .await
        .unwrap()
        .revision;

    let (session, mut receiver) = watcher.stream_with_capacity(8).split();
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
    let _ = receiver.recv().await.unwrap().unwrap();

    session.progress().await.unwrap();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/manual-barrier-1")),
                prev_kv: false,
            },
            start_revision: i64::MAX,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = receiver.recv().await.unwrap().unwrap();
    let t1 = store.current_revision().await.unwrap();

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
    session.progress().await.unwrap();
    session
        .create(WatchCreate {
            filter: WatchFilter {
                keys: KeySpan::Point(Bytes::from_static(b"/registry/pods/manual-barrier-2")),
                prev_kv: false,
            },
            start_revision: i64::MAX,
            progress_notify: false,
        })
        .await
        .unwrap();
    let _ = receiver.recv().await.unwrap().unwrap();
    let t2 = store.current_revision().await.unwrap();

    let p1 = store
        .change_page(1, t1, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p1);

    let mut saw_v1 = false;
    let mut first_progress = None;
    while !saw_v1 || first_progress.is_none() {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { events, .. } => {
                if events.iter().any(|e| e.kv.mod_revision == r1) {
                    saw_v1 = true;
                }
            }
            StreamMsg::Progress { revision, .. } => {
                first_progress = Some(revision);
            }
            StreamMsg::Created { .. } | StreamMsg::Canceled { .. } => {}
        }
    }
    let first_progress = first_progress.unwrap();
    assert!(first_progress >= r1 && first_progress < r2);

    let p23 = store
        .change_page(t1 + 1, t2, None, true, page_limit())
        .await
        .unwrap();
    watcher.publish(p23);
    let mut saw_v3 = false;
    let mut second_progress = 0;
    while !saw_v3 || second_progress < r3 {
        match tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            StreamMsg::Event { events, .. } => {
                if events.iter().any(|e| e.kv.mod_revision == r3) {
                    saw_v3 = true;
                }
            }
            StreamMsg::Progress { revision, .. } => second_progress = second_progress.max(revision),
            StreamMsg::Created { .. } | StreamMsg::Canceled { .. } => {}
        }
    }
    assert!(second_progress >= r3);
}

struct TxFinishRecorderState {
    watch_head: std::sync::atomic::AtomicUsize,
    watch_sync: std::sync::atomic::AtomicUsize,
    notify: tokio::sync::Notify,
}

impl TxFinishRecorderState {
    fn new() -> Self {
        Self {
            watch_head: std::sync::atomic::AtomicUsize::new(0),
            watch_sync: std::sync::atomic::AtomicUsize::new(0),
            notify: tokio::sync::Notify::new(),
        }
    }
}

struct TxFinishHandle {
    counter: Option<&'static str>,
    state: Arc<TxFinishRecorderState>,
}

impl metrics::HistogramFn for TxFinishHandle {
    fn record(&self, _value: f64) {
        match self.counter {
            Some("watch_head") => {
                self.state
                    .watch_head
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
            }
            Some("watch_sync") => {
                self.state
                    .watch_sync
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
            }
            _ => {}
        }
        self.state.notify.notify_waiters();
    }
}

struct TxFinishRecorder(Arc<TxFinishRecorderState>);

impl metrics::Recorder for TxFinishRecorder {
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
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Counter {
        metrics::Counter::noop()
    }

    fn register_gauge(
        &self,
        _key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        if key.name() != "kubefoundation_tx_duration_seconds"
            || !key
                .labels()
                .any(|l| l.key() == "outcome" && l.value() == "ok")
        {
            return metrics::Histogram::noop();
        }
        let counter = key
            .labels()
            .find(|l| l.key() == "op")
            .and_then(|l| match l.value() {
                "watch_head" => Some("watch_head"),
                "watch_sync" => Some("watch_sync"),
                _ => None,
            });
        match counter {
            Some(op) => metrics::Histogram::from_arc(Arc::new(TxFinishHandle {
                counter: Some(op),
                state: Arc::clone(&self.0),
            })),
            None => metrics::Histogram::noop(),
        }
    }
}

enum ScriptStep {
    Cmd(crate::watcher::StreamCmd),
    NotifyCmd {
        cmd: crate::watcher::StreamCmd,
        notify: Option<tokio::sync::oneshot::Sender<()>>,
    },
    PublishAndCreate {
        watcher: Arc<Watcher>,
        page: crate::command::ChangePage,
        create: WatchCreate,
        armed: Option<tokio::sync::oneshot::Sender<()>>,
    },
}

struct ScriptedInbound(tokio::sync::mpsc::UnboundedReceiver<ScriptStep>);

impl futures::Stream for ScriptedInbound {
    type Item = Result<crate::watcher::StreamCmd, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.0.poll_recv(cx) {
            std::task::Poll::Ready(Some(ScriptStep::Cmd(cmd))) => {
                std::task::Poll::Ready(Some(Ok(cmd)))
            }
            std::task::Poll::Ready(Some(ScriptStep::NotifyCmd { cmd, mut notify })) => {
                if let Some(tx) = notify.take() {
                    let _ = tx.send(());
                }
                std::task::Poll::Ready(Some(Ok(cmd)))
            }
            std::task::Poll::Ready(Some(ScriptStep::PublishAndCreate {
                watcher,
                page,
                create,
                mut armed,
            })) => {
                watcher.publish(page);
                if let Some(tx) = armed.take() {
                    let _ = tx.send(());
                }
                std::task::Poll::Ready(Some(Ok(crate::watcher::StreamCmd::Create(create))))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

#[test]
fn test_watch_ready_cmd_during_flush_progress() {
    let tx_state = Arc::new(TxFinishRecorderState::new());
    let recorder = TxFinishRecorder(Arc::clone(&tx_state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let store = Arc::new(super::super::new_store().await);
            let (stop_tx, stopped) = tokio::sync::watch::channel(false);
            let watcher = new_watcher(
                &store,
                stopped,
                WatchConfig {
                    event_queue: 1,
                    progress_interval_ms: 60_000,
                    ..WatchConfig::default()
                },
            )
            .await;
            let head_init = watcher.head();
            let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
            let mut receiver = watcher.stream_with(ScriptedInbound(cmd_rx));

            let key_a = b"/registry/pods/stall-a";
            let key_b = b"/registry/pods/stall-b";
            cmd_tx
                .send(ScriptStep::Cmd(crate::watcher::StreamCmd::Create(
                    WatchCreate {
                        filter: WatchFilter {
                            keys: KeySpan::Point(Bytes::from_static(key_a)),
                            prev_kv: true,
                        },
                        start_revision: 0,
                        progress_notify: false,
                    },
                )))
                .unwrap();
            let StreamMsg::Created {
                watch_id: watch_a, ..
            } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
            else {
                panic!("expected watch_a Created");
            };

            let r1 = store
                .cas_txn(put_txn(key_a, b"v1", 0))
                .await
                .unwrap()
                .revision;
            assert!(r1 > head_init);

            let (prog_done_tx, prog_done_rx) = tokio::sync::oneshot::channel();
            cmd_tx
                .send(ScriptStep::Cmd(crate::watcher::StreamCmd::Progress))
                .unwrap();
            cmd_tx
                .send(ScriptStep::NotifyCmd {
                    cmd: crate::watcher::StreamCmd::Cancel(-999),
                    notify: Some(prog_done_tx),
                })
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), prog_done_rx)
                .await
                .unwrap()
                .unwrap();

            let r2 = store
                .cas_txn(put_txn(key_a, b"v2", r1))
                .await
                .unwrap()
                .revision;
            let p1 = store
                .change_page(head_init + 1, r2, None, true, page_limit())
                .await
                .unwrap();
            let target_watch_head = tx_state
                .watch_head
                .load(std::sync::atomic::Ordering::Acquire)
                + 1;
            let (armed_tx, armed_rx) = tokio::sync::oneshot::channel();
            cmd_tx
                .send(ScriptStep::PublishAndCreate {
                    watcher: Arc::clone(&watcher),
                    page: p1,
                    create: WatchCreate {
                        filter: WatchFilter {
                            keys: KeySpan::Point(Bytes::from_static(key_b)),
                            prev_kv: true,
                        },
                        start_revision: 0,
                        progress_notify: false,
                    },
                    armed: Some(armed_tx),
                })
                .unwrap();

            tokio::time::timeout(Duration::from_secs(5), armed_rx)
                .await
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let notified = tx_state.notify.notified();
                    if tx_state
                        .watch_head
                        .load(std::sync::atomic::Ordering::Acquire)
                        >= target_watch_head
                    {
                        break;
                    }
                    notified.await;
                }
            })
            .await
            .unwrap();
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }

            let first = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Event {
                watch_id, events, ..
            } = first
            else {
                panic!("expected stalled event first");
            };
            assert_eq!(watch_id, watch_a);
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].kv.mod_revision, r1);
            assert_eq!(events[1].kv.mod_revision, r2);

            let second = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Progress { revision, .. } = second else {
                panic!("expected manual progress second");
            };
            assert!(revision >= r2);

            let third = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Created {
                watch_id: watch_b, ..
            } = third
            else {
                panic!("expected watch_b Created without waiting for extra traffic");
            };
            assert_ne!(watch_b, watch_a);

            let r3 = store
                .cas_txn(put_txn(key_b, b"b1", 0))
                .await
                .unwrap()
                .revision;
            let p2 = store
                .change_page(r2 + 1, r3, None, true, page_limit())
                .await
                .unwrap();
            watcher.publish(p2);
            let fourth = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Event {
                watch_id, events, ..
            } = fourth
            else {
                panic!("expected watch_b live event");
            };
            assert_eq!(watch_id, watch_b);
            assert_eq!(events[0].kv.mod_revision, r3);

            drop(cmd_tx);
            let _ = stop_tx.send(true);
            drop(receiver);
        });
    });
}

#[test]
fn test_watch_sync_ready_during_flush_progress() {
    let tx_state = Arc::new(TxFinishRecorderState::new());
    let recorder = TxFinishRecorder(Arc::clone(&tx_state));
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let store = Arc::new(super::super::new_store().await);
            let (stop_tx, stopped) = tokio::sync::watch::channel(false);
            let watcher = new_watcher(
                &store,
                stopped,
                WatchConfig {
                    broadcast_capacity: 2,
                    recent_max_pages: 0,
                    recent_bytes: 0,
                    page_bytes: 1,
                    event_queue: 1,
                    progress_interval_ms: 60_000,
                    ..WatchConfig::default()
                },
            )
            .await;
            let head_init = watcher.head();
            let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
            let mut receiver = watcher.stream_with(ScriptedInbound(cmd_rx));

            let key_s = b"/registry/pods/sync-ready-solo";
            let key_unused = b"/registry/pods/sync-ready-barrier";

            cmd_tx
                .send(ScriptStep::Cmd(crate::watcher::StreamCmd::Create(
                    WatchCreate {
                        filter: WatchFilter {
                            keys: KeySpan::Point(Bytes::from_static(key_s)),
                            prev_kv: true,
                        },
                        start_revision: 0,
                        progress_notify: false,
                    },
                )))
                .unwrap();
            let StreamMsg::Created { watch_id: id_s, .. } =
                tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
            else {
                panic!("expected id_s Created");
            };

            let r_barrier = store
                .cas_txn(put_txn(key_unused, b"b0", 0))
                .await
                .unwrap()
                .revision;
            assert!(r_barrier > head_init);

            let (prog_done_tx, prog_done_rx) = tokio::sync::oneshot::channel();
            cmd_tx
                .send(ScriptStep::Cmd(crate::watcher::StreamCmd::Progress))
                .unwrap();
            cmd_tx
                .send(ScriptStep::NotifyCmd {
                    cmd: crate::watcher::StreamCmd::Cancel(-999),
                    notify: Some(prog_done_tx),
                })
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), prog_done_rx)
                .await
                .unwrap()
                .unwrap();

            let r1 = store
                .cas_txn(put_txn(key_s, b"s1", 0))
                .await
                .unwrap()
                .revision;
            let r2 = store
                .cas_txn(put_txn(key_s, b"s2", r1))
                .await
                .unwrap()
                .revision;
            let r_pad = store
                .cas_txn(put_txn(key_unused, b"b1", r_barrier))
                .await
                .unwrap()
                .revision;
            assert!(r1 > r_barrier && r2 > r1 && r_pad > r2);

            let p1 = store
                .change_page(head_init + 1, r_barrier, None, true, page_limit())
                .await
                .unwrap();
            let p2 = store
                .change_page(r_barrier + 1, r1, None, true, page_limit())
                .await
                .unwrap();
            let p3 = store
                .change_page(r1 + 1, r2, None, true, page_limit())
                .await
                .unwrap();
            let p4 = store
                .change_page(r2 + 1, r_pad, None, true, page_limit())
                .await
                .unwrap();

            watcher.publish(p1);
            watcher.publish(p2);
            watcher.publish(p3);
            watcher.publish(p4);

            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let notified = tx_state.notify.notified();
                    if tx_state
                        .watch_sync
                        .load(std::sync::atomic::Ordering::Acquire)
                        >= 2
                    {
                        break;
                    }
                    notified.await;
                }
            })
            .await
            .unwrap();
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }

            let first = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Event {
                watch_id, events, ..
            } = first
            else {
                panic!("expected first sync event");
            };
            assert_eq!(watch_id, id_s);
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].kv.mod_revision, r1);
            assert_eq!(events[0].kv.value.as_ref(), b"s1");

            let second = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Progress { revision, .. } = second else {
                panic!("expected manual progress second");
            };
            assert!(revision >= r1);

            let third = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Event {
                watch_id, events, ..
            } = third
            else {
                panic!("expected second ready sync event without extra wakeup");
            };
            assert_eq!(watch_id, id_s);
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].kv.mod_revision, r2);
            assert_eq!(events[0].kv.value.as_ref(), b"s2");
            assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"s1");

            let r_live = store
                .cas_txn(put_txn(key_s, b"s3", r2))
                .await
                .unwrap()
                .revision;
            let p_live = store
                .change_page(r_pad + 1, r_live, None, true, page_limit())
                .await
                .unwrap();
            watcher.publish(p_live);
            let fourth = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let StreamMsg::Event {
                watch_id, events, ..
            } = fourth
            else {
                panic!("expected post-sync live event");
            };
            assert_eq!(watch_id, id_s);
            assert_eq!(events[0].kv.mod_revision, r_live);
            assert_eq!(events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"s2");

            drop(cmd_tx);
            let _ = stop_tx.send(true);
            drop(receiver);
        });
    });
}
