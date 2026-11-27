use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::cluster_meta::{self, ClusterDb};
use crate::command::KeySpan;
use crate::config::{ElectionConfig, MvccConfig, WatchConfig};
use crate::fdb::{TxBudget, WritePolicy, WriteStep};
use crate::layout::{Layout, Meta};
use crate::metrics::TxOp;
use crate::mvcc::Mvcc;
use crate::{Error, election};

#[tokio::test]
async fn test_fdb_read_error() {
    let store = new_store().await;
    let error = store
        .cluster
        .db
        .read(TxOp::Range, TxBudget::Op, &(), |tx, ()| {
            Box::pin(async move { tx.get(b"\xff\x01invalid", false).await.map_err(Error::from) })
        })
        .await
        .err()
        .expect("invalid FDB key must fail");
    assert!(matches!(error, Error::Fdb(e) if e.code() == 2004));
}

struct TxOutcomeRecorder(Arc<Mutex<Vec<(String, String)>>>);

struct TxDurationHistogram {
    op: String,
    outcome: String,
    events: Arc<Mutex<Vec<(String, String)>>>,
}

impl metrics::HistogramFn for TxDurationHistogram {
    fn record(&self, _value: f64) {
        self.events
            .lock()
            .unwrap()
            .push((self.op.clone(), self.outcome.clone()));
    }
}

impl metrics::Recorder for TxOutcomeRecorder {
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
        if key.name() != "kubefoundation_tx_duration_seconds" {
            return metrics::Histogram::noop();
        }
        let op = key
            .labels()
            .find(|l| l.key() == "op")
            .map_or("", |l| l.value())
            .to_string();
        let outcome = key
            .labels()
            .find(|l| l.key() == "outcome")
            .map_or("", |l| l.value())
            .to_string();
        metrics::Histogram::from_arc(Arc::new(TxDurationHistogram {
            op,
            outcome,
            events: Arc::clone(&self.0),
        }))
    }
}

pub(super) type TxReadSamples = Arc<Mutex<Vec<(String, &'static str, u64)>>>;

pub(super) struct TxBytesReadRecorder(pub(super) TxReadSamples);

struct TxBytesHistogram {
    op: String,
    kind: &'static str,
    samples: TxReadSamples,
}

impl metrics::HistogramFn for TxBytesHistogram {
    fn record(&self, value: f64) {
        self.samples
            .lock()
            .unwrap()
            .push((self.op.clone(), self.kind, value as u64));
    }
}

impl metrics::Recorder for TxBytesReadRecorder {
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
        let kind = match key.name() {
            "kubefoundation_tx_bytes_read" => "bytes",
            "kubefoundation_tx_attempts" => "attempts",
            _ => return metrics::Histogram::noop(),
        };
        let op = key
            .labels()
            .find(|l| l.key() == "op")
            .map_or("", |l| l.value())
            .to_string();
        metrics::Histogram::from_arc(Arc::new(TxBytesHistogram {
            op,
            kind,
            samples: Arc::clone(&self.0),
        }))
    }
}

pub(super) fn watch_recover_single_attempt_bytes(samples: &TxReadSamples) -> Option<u64> {
    let guard = samples.lock().unwrap();
    let mut bytes = None;
    let mut attempts = None;
    for (op, kind, val) in guard.iter() {
        if op != "watch_recover" {
            continue;
        }
        match *kind {
            "bytes" => bytes = Some(bytes.unwrap_or(0) + *val),
            "attempts" => attempts = Some(attempts.unwrap_or(0) + *val),
            _ => {}
        }
    }
    (attempts == Some(1)).then_some(bytes?)
}

#[tokio::test]
async fn test_at_most_once_retry() {
    let store = new_store().await;
    let key = b"/registry/pods/at-most-once";
    let base_head = store.commit_tracker().latest_buffered_rev().unwrap_or(0);

    let attempt = std::sync::atomic::AtomicUsize::new(0);
    let retry_deadline = tokio::time::Instant::now() + Duration::from_millis(800);
    let ctx = (key.as_slice(), &attempt);
    let (committed_val, committed_rev) = store
        .write_events(
            TxOp::TxnCas,
            TxBudget::Deadline(retry_deadline),
            &ctx,
            |mvcc, &(key_ref, attempt), txn| {
                Box::pin(async move {
                    let cur = attempt.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    let latest_key = mvcc.cluster.layout.pack_latest_key(key_ref);
                    let (rv, _) = futures::try_join!(
                        async { txn.tx().get_read_version().await.map_err(Error::from) },
                        async { txn.tx().get(&latest_key, false).await.map_err(Error::from) },
                    )?;
                    if cur == 1 {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        let blocker = mvcc.cluster.db.tx(TxOp::TxnCas).unwrap();
                        blocker.add_write_conflict(&latest_key).unwrap();
                        blocker.commit().await.unwrap();
                    } else {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    txn.set_read_version(rv);
                    txn.put(
                        &Bytes::copy_from_slice(key_ref),
                        &Bytes::from_static(b"v1"),
                        0,
                        None,
                        None,
                    )?;
                    Ok(WriteStep::Commit(cur))
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(committed_val, 2);
    let head_after_commit = committed_rev.unwrap();
    assert!(head_after_commit > base_head);
    assert_eq!(
        store.commit_tracker().latest_buffered_rev(),
        Some(head_after_commit)
    );

    let past = tokio::time::Instant::now() - Duration::from_secs(1);
    let err = store
        .cluster
        .db
        .write(
            TxOp::TxnCas,
            WritePolicy::AtMostOnce,
            TxBudget::Deadline(past),
            &(),
            |_, ()| Box::pin(async { Ok(WriteStep::Done(())) }),
        )
        .await
        .expect_err("expired deadline must fail");
    assert!(matches!(err, Error::Timeout));

    let expired_key = b"/registry/pods/at-most-once-expired";
    let near = tokio::time::Instant::now() + Duration::from_millis(50);
    let err = store
        .write_events(
            TxOp::TxnCas,
            TxBudget::Deadline(near),
            expired_key.as_slice(),
            |_, key_ref, txn| {
                Box::pin(async move {
                    let rv = txn.tx().get_read_version().await?;
                    txn.set_read_version(rv);
                    txn.put(
                        &Bytes::copy_from_slice(key_ref),
                        &Bytes::from_static(b"never"),
                        0,
                        None,
                        None,
                    )?;
                    tokio::time::sleep(Duration::from_millis(70)).await;
                    Ok(WriteStep::Commit(()))
                })
            },
        )
        .await
        .expect_err("expired AtMostOnce write must timeout");
    assert!(matches!(err, Error::Timeout));
    assert_eq!(
        store.range(point_query(expired_key)).await.unwrap().count,
        0
    );
    assert_eq!(
        store.commit_tracker().latest_buffered_rev(),
        Some(head_after_commit)
    );

    let done_expired = store
        .write_events(
            TxOp::TxnCas,
            TxBudget::Deadline(tokio::time::Instant::now() + Duration::from_millis(40)),
            &(),
            |_, (), _| {
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Ok(WriteStep::Done(()))
                })
            },
        )
        .await
        .expect_err("expired WriteStep::Done must timeout");
    assert!(matches!(done_expired, Error::Timeout));

    let events = Arc::new(Mutex::new(Vec::new()));
    let recorder = TxOutcomeRecorder(Arc::clone(&events));
    let _guard = metrics::set_default_local_recorder(&recorder);

    let near = tokio::time::Instant::now() + Duration::from_millis(40);
    let err = store
        .cluster
        .db
        .write_stamped(
            TxOp::TxnCas,
            WritePolicy::AtMostOnce,
            TxBudget::Deadline(near),
            &(&store, expired_key.as_slice()),
            |tx, &(mvcc, key_ref)| {
                Box::pin(async move {
                    let mut mtxn = mvcc.new_txn(tx);
                    mtxn.put(
                        &Bytes::copy_from_slice(key_ref),
                        &Bytes::from_static(b"never"),
                        0,
                        None,
                        None,
                    )?;
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Ok(WriteStep::Commit(()))
                })
            },
        )
        .await
        .err()
        .expect("expired write_stamped must timeout");
    assert!(matches!(err, Error::Timeout));
    assert_eq!(
        store.range(point_query(expired_key)).await.unwrap().count,
        0
    );

    let cancel_fut = store.cluster.db.write(
        TxOp::ElectionStepDown,
        WritePolicy::ReplaySafe,
        TxBudget::Deadline(tokio::time::Instant::now() + Duration::from_secs(1)),
        &(),
        |_, ()| {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(WriteStep::Done(()))
            })
        },
    );
    let _ = tokio::time::timeout(Duration::from_millis(20), cancel_fut).await;

    let emitted = events.lock().unwrap().clone();
    assert!(emitted.contains(&("txn_cas".to_string(), "timeout".to_string())));
    assert!(emitted.contains(&("election_step_down".to_string(), "cancelled".to_string())));

    let miss_out = store.cas_txn(put_txn(key, b"v2", 999_999)).await.unwrap();
    assert!(!miss_out.succeeded);
    assert_eq!(
        store.commit_tracker().latest_buffered_rev(),
        Some(head_after_commit)
    );
}

#[tokio::test]
async fn test_idempotent_campaign() {
    let cluster_id = random_cluster();
    let db = fdb();
    let layout = Layout::new(cluster_id);
    cluster_meta::ensure_cluster_meta(&db, &layout)
        .await
        .unwrap();

    let cfg = ElectionConfig::default();
    let owner_a = [2u8; 16];
    let owner_b = [3u8; 16];

    let won = election::try_campaign(&db, &layout, cfg, owner_a, 0, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(won.fence.epoch(), 1);
    assert_eq!(won.fence.owner(), owner_a);

    let replayed = election::try_campaign(&db, &layout, cfg, owner_a, 0, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replayed.fence.epoch(), 1);
    assert_eq!(replayed.fence.owner(), owner_a);

    let preempted = election::try_campaign(&db, &layout, cfg, owner_b, 0, 0)
        .await
        .unwrap();
    assert!(preempted.is_none());

    let mut observed = None;
    let mut last_progress = tokio::time::Instant::now();
    let outcome = election::observe_and_watch(
        &db,
        &layout,
        cfg,
        owner_a,
        &mut observed,
        &mut last_progress,
    )
    .await
    .unwrap();
    let (prev_epoch, prev_seq) = match outcome {
        election::ObserveOutcome::Campaign {
            prev_epoch,
            prev_seq,
        } => (prev_epoch, prev_seq),
        election::ObserveOutcome::Wait { .. } => {
            panic!("orphaned own active epoch must trigger immediate reclaim")
        }
    };
    assert_eq!(prev_epoch, 1);
    assert_eq!(prev_seq, 1);

    let reclaimed = election::try_campaign(&db, &layout, cfg, owner_a, prev_epoch, prev_seq)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reclaimed.fence.epoch(), 2);
    assert_eq!(reclaimed.fence.owner(), owner_a);

    let mut other_observed = None;
    let mut other_progress = tokio::time::Instant::now();
    let other_outcome = election::observe_and_watch(
        &db,
        &layout,
        cfg,
        owner_b,
        &mut other_observed,
        &mut other_progress,
    )
    .await
    .unwrap();
    assert!(matches!(
        other_outcome,
        election::ObserveOutcome::Wait { .. }
    ));
    assert_eq!(other_observed, Some((2, 1)));
}

#[tokio::test]
async fn test_delete_prev_kv_page_budget() {
    let store = new_store().await;
    let payload = vec![b'p'; 4096];
    let mut revs = Vec::new();
    for i in 0..4usize {
        let key = format!("/registry/pods/cold-del-{i}");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), &payload, 0))
            .await
            .unwrap()
            .revision;
        revs.push((key, rev));
    }

    let tracker = store.commit_tracker();
    while let crate::commit::CommitAction::Publish { batches } =
        tracker.poll_action(1024 * 1024, 0, Duration::ZERO, Duration::from_millis(50))
    {
        tracker.finish_drain(batches.last().unwrap().revision);
    }

    for (key, rev) in &revs {
        store
            .cas_txn(delete_txn(key.as_bytes(), *rev))
            .await
            .unwrap();
    }

    let mut drained_turns = 0usize;
    while let crate::commit::CommitAction::Publish { batches } =
        tracker.poll_action(6 * 1024, 0, Duration::ZERO, Duration::from_millis(50))
    {
        assert_eq!(batches.len(), 1);
        assert!(batches[0].bytes > 4096);
        tracker.finish_drain(batches[0].revision);
        drained_turns += 1;
    }
    assert_eq!(drained_turns, 4);
}

#[tokio::test]
async fn test_recover_dirty_barrier() {
    let cluster_id = random_cluster();
    let cluster = ClusterDb::open(fdb(), cluster_id).await.unwrap();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let leadership = election::campaign_until_leader(
        &cluster.db,
        &cluster.layout,
        ElectionConfig::default(),
        stop_rx.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let (initial_head, compact) = Mvcc::read_head(&cluster).await.unwrap();
    let watch_cfg = WatchConfig {
        page_bytes: 256,
        bucket_page: 4,
        publish_batch_ms: 0,
        ..WatchConfig::default()
    };
    let tracker = Arc::new(crate::commit::CommitTracker::new(
        initial_head,
        watch_cfg.publish_buffer_bytes,
    ));
    let store = Arc::new(Mvcc::open_leader(
        cluster,
        Arc::clone(&leadership.fence),
        MvccConfig::default(),
        Arc::clone(&tracker),
        compact,
    ));
    let watcher = Arc::new(crate::watcher::Watcher::new(
        Arc::clone(&store),
        Arc::clone(&tracker),
        initial_head,
        stop_rx,
        watch_cfg,
    ));

    let (session, mut receiver) = watcher.stream_with_capacity(64).split();
    session
        .create(crate::command::WatchCreate {
            filter: crate::command::WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/recover-barrier-")),
                prev_kv: false,
            },
            start_revision: initial_head + 1,
            progress_notify: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        receiver.recv().await.unwrap().unwrap(),
        crate::watcher::StreamMsg::Created { .. }
    ));

    let payload = vec![b'v'; 300];
    let mut expected_revs = Vec::new();
    for i in 0..24usize {
        let key = format!("/registry/pods/recover-barrier-{i:02}");
        let rev = store
            .cas_txn(put_txn(key.as_bytes(), &payload, 0))
            .await
            .unwrap()
            .revision;
        expected_revs.push(rev);
    }

    let g_unknown = tracker.register_inflight(initial_head + 1);
    drop(g_unknown);
    assert_eq!(
        tracker.dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );

    let events = Arc::new(Mutex::new(Vec::new()));
    let recorder = TxOutcomeRecorder(Arc::clone(&events));
    let _rec_guard = metrics::set_default_local_recorder(&recorder);

    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));

    let mut received_revs = Vec::new();
    let crate::watcher::StreamMsg::Event {
        events: first_events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected first recovered event page");
    };
    received_revs.extend(first_events.into_iter().map(|e| e.kv.mod_revision));
    assert_eq!(tracker.dirty_reason(), None);
    let g_mid = tracker.register_inflight(*expected_revs.last().unwrap() + 1);
    drop(g_mid);

    let mid_rev = store
        .cas_txn(put_txn(b"/registry/pods/recover-barrier-mid", &payload, 0))
        .await
        .unwrap()
        .revision;
    expected_revs.push(mid_rev);

    while received_revs.len() < expected_revs.len() {
        if let crate::watcher::StreamMsg::Event {
            events: page_events,
            ..
        } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            received_revs.extend(page_events.into_iter().map(|e| e.kv.mod_revision));
        }
    }
    assert_eq!(received_revs, expected_revs);
    let wait_start = tokio::time::Instant::now();
    loop {
        let barriers = events
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, outcome)| op == "watch_barrier" && outcome == "ok")
            .count();
        if barriers >= 2 && tracker.dirty_reason().is_none() {
            break;
        }
        assert!(wait_start.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (barrier_count, recover_count) = {
        let emitted = events.lock().unwrap();
        let barriers = emitted
            .iter()
            .filter(|(op, outcome)| op == "watch_barrier" && outcome == "ok")
            .count();
        let recovers = emitted
            .iter()
            .filter(|(op, outcome)| op == "watch_recover" && outcome == "ok")
            .count();
        (barriers, recovers)
    };
    assert_eq!(barrier_count, 2);
    assert!(recover_count >= 10);

    stop_tx.send_replace(true);
    tokio::time::timeout(Duration::from_secs(2), publisher)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let stop_cluster_id = random_cluster();
    let stop_cluster = ClusterDb::open(fdb(), stop_cluster_id).await.unwrap();
    let (stop_tx2, stop_rx2) = tokio::sync::watch::channel(false);
    let stop_leadership = election::campaign_until_leader(
        &stop_cluster.db,
        &stop_cluster.layout,
        ElectionConfig::default(),
        stop_rx2.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let (stop_head, stop_compact) = Mvcc::read_head(&stop_cluster).await.unwrap();
    let tracker2 = Arc::new(crate::commit::CommitTracker::new(
        stop_head,
        watch_cfg.publish_buffer_bytes,
    ));
    let store2 = Arc::new(Mvcc::open_leader(
        stop_cluster,
        Arc::clone(&stop_leadership.fence),
        MvccConfig::default(),
        Arc::clone(&tracker2),
        stop_compact,
    ));
    let watcher2 = Arc::new(crate::watcher::Watcher::new(
        Arc::clone(&store2),
        Arc::clone(&tracker2),
        stop_head,
        stop_rx2,
        watch_cfg,
    ));

    let (session2, mut receiver2) = watcher2.stream_with_capacity(64).split();
    session2
        .create(crate::command::WatchCreate {
            filter: crate::command::WatchFilter {
                keys: KeySpan::From(Bytes::from_static(b"/registry/pods/recover-stop-")),
                prev_kv: false,
            },
            start_revision: stop_head + 1,
            progress_notify: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        receiver2.recv().await.unwrap().unwrap(),
        crate::watcher::StreamMsg::Created { .. }
    ));

    for i in 0..24usize {
        let key = format!("/registry/pods/recover-stop-{i:02}");
        store2
            .cas_txn(put_txn(key.as_bytes(), &payload, 0))
            .await
            .unwrap();
    }
    let g_stop = tracker2.register_inflight(stop_head + 1);
    drop(g_stop);
    assert_eq!(
        tracker2.dirty_reason(),
        Some(crate::commit::DirtyReason::UnknownCommit)
    );

    let publisher2 = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher2)));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), receiver2.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        crate::watcher::StreamMsg::Event { .. }
    ));
    assert_eq!(tracker2.dirty_reason(), None);
    stop_tx2.send_replace(true);
    tokio::time::timeout(Duration::from_secs(2), publisher2)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn test_post_commit_deadline_elapsed() {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake};

    struct NotifyWaker(tokio::sync::Notify);
    impl Wake for NotifyWaker {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.notify_one();
        }
    }

    let store = new_store().await;

    let plain_key = store.cluster.layout.pack_meta_key(Meta::CompactRevision);
    let plain_started = Arc::new(AtomicBool::new(false));
    let plain_deadline = tokio::time::Instant::now() + Duration::from_millis(120);
    let plain_ctx = (plain_key.as_slice(), Arc::clone(&plain_started));
    let mut plain_fut = Box::pin(store.cluster.db.write(
        TxOp::ClusterMeta,
        WritePolicy::ReplaySafe,
        TxBudget::Deadline(plain_deadline),
        &plain_ctx,
        |tx, (key, started)| {
            Box::pin(async move {
                let raw = tx.get(key, false).await?.unwrap();
                tx.set(key, &raw);
                started.store(true, Ordering::Release);
                Ok(WriteStep::Commit(7u64))
            })
        },
    ));
    let waker_state = Arc::new(NotifyWaker(tokio::sync::Notify::new()));
    let waker = std::task::Waker::from(Arc::clone(&waker_state));
    let mut plain_done = None;
    loop {
        let notified = waker_state.0.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut cx = Context::from_waker(&waker);
        match plain_fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => {
                plain_done = Some(res);
                break;
            }
            Poll::Pending => {
                if plain_started.load(Ordering::Acquire) {
                    break;
                }
                notified.await;
            }
        }
    }
    let plain_res = match plain_done {
        Some(res) => res,
        None => {
            std::thread::sleep(Duration::from_millis(180));
            assert!(tokio::time::Instant::now() >= plain_deadline);
            plain_fut.await
        }
    };
    assert_eq!(plain_res.unwrap(), 7);

    let stamped_key = Bytes::from_static(b"/registry/pods/post-commit-deadline");
    let stamped_deadline = tokio::time::Instant::now() + Duration::from_millis(120);
    let mut stamped_fut = Box::pin(store.write_events(
        TxOp::TxnCas,
        TxBudget::Deadline(stamped_deadline),
        &stamped_key,
        |mvcc, key, txn| {
            Box::pin(async move {
                let rv = txn.tx().get_read_version().await?;
                mvcc.fence_leader(txn.tx()).await?;
                txn.set_read_version(rv);
                txn.put(key, &Bytes::from_static(b"committed"), 0, None, None)?;
                Ok(WriteStep::Commit(()))
            })
        },
    ));
    let waker_state2 = Arc::new(NotifyWaker(tokio::sync::Notify::new()));
    let waker2 = std::task::Waker::from(Arc::clone(&waker_state2));
    let mut stamped_done = None;
    loop {
        let notified = waker_state2.0.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut cx = Context::from_waker(&waker2);
        match stamped_fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => {
                stamped_done = Some(res);
                break;
            }
            Poll::Pending => {
                if store.commit_tracker().has_inflight() {
                    break;
                }
                notified.await;
            }
        }
    }
    let (_, rev) = match stamped_done {
        Some(res) => res.unwrap(),
        None => {
            std::thread::sleep(Duration::from_millis(180));
            assert!(tokio::time::Instant::now() >= stamped_deadline);
            stamped_fut.await.unwrap()
        }
    };
    assert!(rev.is_some());
    assert_eq!(store.commit_tracker().dirty_reason(), None);
    assert_eq!(
        store.range(point_query(&stamped_key)).await.unwrap().count,
        1
    );
}
