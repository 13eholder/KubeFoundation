use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant as TokioInstant;

use super::counter::counter_target;
use super::range::{
    BatchCandidate, SelectedRow, VisibleRecord, WindowStatus, batch_window_status, build_subranges,
    drive_with_background, open_subrange_streams, select_batch_rows,
};
use crate::Error;
use crate::command::{KeySpan, KeyValue};
use crate::layout::KeyValueMeta;
use crate::rev::CommitVersion;

fn span(start: &[u8], end: Option<&[u8]>) -> KeySpan {
    let start = Bytes::copy_from_slice(start);
    match end {
        Some(end) => KeySpan::Range {
            start,
            end: Bytes::copy_from_slice(end),
        },
        None => KeySpan::From(start),
    }
}

type FastPathCase<'a> = (&'a [u8], Option<&'a [u8]>, Option<&'a [u8]>);

#[test]
fn test_fast_path() {
    let cases: &[FastPathCase<'_>] = &[
        (b"/registry/", Some(b"/registry0"), Some(b"/")),
        (
            b"/registry/pods/default/",
            Some(b"/registry/pods/default0"),
            Some(b"/pods/default/"),
        ),
        (b"/registry//", Some(b"/registry/0"), Some(b"//")),
        (
            b"/registry/bin/\x00\xff/",
            Some(b"/registry/bin/\x00\xff0"),
            Some(b"/bin/\x00\xff/"),
        ),
        (
            b"/registry/1/2/3/4/",
            Some(b"/registry/1/2/3/40"),
            Some(b"/1/2/3/4/"),
        ),
        (b"/registry/1/2/3/4/5/", Some(b"/registry/1/2/3/4/50"), None),
        (b"/registry/", Some(b"/registry1"), None),
        (b"/registry/pods/", Some(b"/registry/podt"), None),
        (b"/registry/pods", Some(b"/registry/podt"), None),
        (b"/registry/pods/", None, None),
        (b"/registry/pods/a", Some(b"/registry/pods0"), None),
        (
            b"/registry/pods/default",
            Some(b"/registry/pods/default0"),
            None,
        ),
        (b"/other/pods/", Some(b"/other/pods0"), None),
    ];
    for &(start, end, expected) in cases {
        let s = span(start, end);
        assert_eq!(counter_target(&s, 0), expected);
    }

    let pods = span(b"/registry/pods/", Some(b"/registry/pods0"));
    assert!(counter_target(&pods, 1).is_none());
    assert!(counter_target(&KeySpan::Point(Bytes::from_static(b"/registry/pods/a")), 0).is_none());
}

struct PendingDropFuture {
    dropped: Arc<AtomicBool>,
}

impl Future for PendingDropFuture {
    type Output = Result<Option<VisibleRecord>, Error>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Pending
    }
}

impl Drop for PendingDropFuture {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

fn sample_meta(ver: i64, raw_len: u32, chunks: u16) -> KeyValueMeta {
    KeyValueMeta {
        commit: CommitVersion::ZERO,
        mod_rev: ver,
        create_rev: 1,
        version: ver,
        raw_len,
        chunks,
        lease: 0,
    }
}

fn sample_kv(key: &'static [u8], value: &'static [u8]) -> KeyValue {
    KeyValue {
        key: Bytes::from_static(key),
        value: Bytes::from_static(value),
        create_revision: 1,
        mod_revision: 1,
        version: 1,
        lease: 0,
    }
}

#[tokio::test]
async fn test_select_batch_rows_early_stop() {
    let dropped = Arc::new(AtomicBool::new(false));
    let candidates = vec![
        BatchCandidate::Ready {
            index: 0,
            kv: sample_kv(b"k0", b"v0"),
        },
        BatchCandidate::NeedHistorical {
            index: 2,
            key: Bytes::from_static(b"k2"),
        },
        BatchCandidate::NeedHistorical {
            index: 4,
            key: Bytes::from_static(b"k4"),
        },
        BatchCandidate::DecodeError(Error::data_loss("trailing corrupt", b"k5")),
    ];

    let dropped_flag = Arc::clone(&dropped);
    let (rows, last_index) = select_batch_rows(candidates, 2, true, 4, move |key| {
        let dropped_flag = Arc::clone(&dropped_flag);
        let fut: Pin<Box<dyn Future<Output = Result<Option<VisibleRecord>, Error>>>> =
            if key.as_ref() == b"k2" {
                Box::pin(async { Ok(Some(VisibleRecord::Meta(sample_meta(2, 5, 1)))) })
            } else {
                Box::pin(PendingDropFuture {
                    dropped: dropped_flag,
                })
            };
        fut
    })
    .await
    .unwrap();

    assert_eq!(rows.len(), 2);
    assert_eq!(last_index, Some(2));
    assert!(dropped.load(Ordering::Acquire));
    assert!(matches!(&rows[0], SelectedRow::Ready(kv) if kv.key.as_ref() == b"k0"));
    assert!(matches!(
        &rows[1],
        SelectedRow::NeedValue {
            key,
            is_latest: false,
            ..
        } if key.as_ref() == b"k2"
    ));

    let keys_only_candidates = vec![BatchCandidate::NeedHistorical {
        index: 3,
        key: Bytes::from_static(b"k3"),
    }];
    let (rows, last_index) = select_batch_rows(keys_only_candidates, 2, false, 4, |_| async {
        Ok(Some(VisibleRecord::Meta(sample_meta(3, 12, 1))))
    })
    .await
    .unwrap();
    assert_eq!(last_index, Some(3));
    assert!(matches!(
        &rows[0],
        SelectedRow::Ready(kv) if kv.key.as_ref() == b"k3" && kv.value.is_empty()
    ));

    let err_candidates = vec![
        BatchCandidate::Ready {
            index: 0,
            kv: sample_kv(b"k0", b"v0"),
        },
        BatchCandidate::DecodeError(Error::data_loss("selected corrupt", b"k1")),
    ];
    let err = select_batch_rows(err_candidates, 2, true, 4, |_| async { Ok(None) })
        .await
        .err()
        .expect("decode error before cap must propagate");
    assert!(matches!(err, Error::DataLoss(_)));
}

#[test]
fn test_subrange_partition() {
    assert!(build_subranges(b"m", b"m", &[b"m"]).is_empty());
    assert!(build_subranges(b"z", b"a", &[b"m"]).is_empty());

    assert_eq!(
        build_subranges(b"b", b"y", &[]),
        vec![(b"b".to_vec(), b"y".to_vec())],
    );
    assert_eq!(
        build_subranges(b"b", b"y", &[b"b", b"y"]),
        vec![(b"b".to_vec(), b"y".to_vec())],
    );

    assert_eq!(
        build_subranges(b"b", b"y", &[b"b", b"f", b"m", b"t", b"y"]),
        vec![
            (b"b".to_vec(), b"f".to_vec()),
            (b"f".to_vec(), b"m".to_vec()),
            (b"m".to_vec(), b"t".to_vec()),
            (b"t".to_vec(), b"y".to_vec()),
        ],
    );

    let messy: &[&[u8]] = &[b"a", b"b", b"f", b"f", b"d", b"m", b"y", b"z"];
    assert_eq!(
        build_subranges(b"b", b"y", messy),
        vec![
            (b"b".to_vec(), b"f".to_vec()),
            (b"f".to_vec(), b"m".to_vec()),
            (b"m".to_vec(), b"y".to_vec()),
        ],
    );
}

#[test]
fn test_batch_window_status() {
    let keys: &[&[u8]] = &[b"k1", b"k2", b"k3"];

    assert_eq!(
        batch_window_status((b"k0", b"k5"), b"k9", 3, true, |i| keys[i], Some(1)).unwrap(),
        WindowStatus::ReachedLimit(b"k3".to_vec()),
    );

    assert_eq!(
        batch_window_status((b"k0", b"k5"), b"k9", 3, true, |i| keys[i], Some(2)).unwrap(),
        WindowStatus::ReachedLimit(b"k3\x00".to_vec()),
    );

    assert_eq!(
        batch_window_status((b"k0", b"k5"), b"k9", 3, false, |i| keys[i], Some(2)).unwrap(),
        WindowStatus::ReachedLimit(b"k5".to_vec()),
    );

    assert_eq!(
        batch_window_status((b"k0", b"k9"), b"k9", 3, false, |i| keys[i], Some(2)).unwrap(),
        WindowStatus::Exhausted,
    );

    assert_eq!(
        batch_window_status((b"k0", b"k5"), b"k9", 3, true, |i| keys[i], None).unwrap(),
        WindowStatus::Continue(b"k3\x00".to_vec()),
    );

    assert_eq!(
        batch_window_status((b"k0", b"k5"), b"k9", 3, false, |i| keys[i], None).unwrap(),
        WindowStatus::Continue(b"k5".to_vec()),
    );

    assert_eq!(
        batch_window_status((b"k0", b"k9"), b"k9", 3, false, |i| keys[i], None).unwrap(),
        WindowStatus::Exhausted,
    );

    let empty_more = batch_window_status((b"k0", b"k5"), b"k9", 0, true, |_| unreachable!(), None);
    assert!(matches!(empty_more, Err(Error::DataLoss(_))));
}

struct PendingUnitDrop {
    polled: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

impl Future for PendingUnitDrop {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        self.polled.store(true, Ordering::Release);
        Poll::Pending
    }
}

impl Drop for PendingUnitDrop {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn test_background_driver_cancel() {
    let polled = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let bg = PendingUnitDrop {
        polled: Arc::clone(&polled),
        dropped: Arc::clone(&dropped),
    };
    let val = drive_with_background(async { Ok(42usize) }, bg)
        .await
        .unwrap();
    assert_eq!(val, 42);
    assert!(polled.load(Ordering::Acquire));
    assert!(dropped.load(Ordering::Acquire));

    let polled_err = Arc::new(AtomicBool::new(false));
    let dropped_err = Arc::new(AtomicBool::new(false));
    let bg_err = PendingUnitDrop {
        polled: Arc::clone(&polled_err),
        dropped: Arc::clone(&dropped_err),
    };
    let res: Result<usize, Error> =
        drive_with_background(async { Err(Error::Timeout) }, bg_err).await;
    assert!(matches!(res, Err(Error::Timeout)));
    assert!(polled_err.load(Ordering::Acquire));
    assert!(dropped_err.load(Ordering::Acquire));
}

struct TrackedBatch {
    more: bool,
    live_counter: Arc<AtomicUsize>,
}

impl Drop for TrackedBatch {
    fn drop(&mut self) {
        self.live_counter.fetch_sub(1, Ordering::AcqRel);
    }
}

#[tokio::test]
async fn test_subrange_prefetch_backpressure() {
    let subranges: Vec<(Vec<u8>, Vec<u8>)> = (0..10u8)
        .map(|i| (vec![b'a' + i], vec![b'a' + i + 1]))
        .collect();
    let started_subranges = Arc::new(AtomicUsize::new(0));
    let fetched_batches = Arc::new(AtomicUsize::new(0));
    let live_batches = Arc::new(AtomicUsize::new(0));
    let peak_live = Arc::new(AtomicUsize::new(0));

    let started_ref = &started_subranges;
    let fetched_ref = &fetched_batches;
    let live_ref = &live_batches;
    let peak_ref = &peak_live;

    let deadline = TokioInstant::now() + Duration::from_secs(10);
    let (mut receivers, producer) =
        open_subrange_streams(subranges, 2, 4, deadline, move |cur, sub_end| async move {
            if cur.len() == 1 {
                started_ref.fetch_add(1, Ordering::AcqRel);
            }
            fetched_ref.fetch_add(1, Ordering::AcqRel);
            let now_live = live_ref.fetch_add(1, Ordering::AcqRel) + 1;
            peak_ref.fetch_max(now_live, Ordering::AcqRel);
            let step = cur.len();
            let more = step < 2;
            let next = more.then(|| {
                let mut n = cur;
                n.push(0);
                assert!(n < sub_end);
                n
            });
            Ok((
                TrackedBatch {
                    more,
                    live_counter: Arc::clone(live_ref),
                },
                next,
            ))
        });

    let consumed = drive_with_background(
        async {
            let first = receivers[0].2.recv().await.unwrap().unwrap();
            for _ in 0..16 {
                tokio::task::yield_now().await;
            }
            assert_eq!(started_subranges.load(Ordering::Acquire), 2);
            assert_eq!(fetched_batches.load(Ordering::Acquire), 4);
            drop(first.batch);
            drop(first.permit);

            let second = receivers[0].2.recv().await.unwrap().unwrap();
            assert!(!second.batch.more);
            drop(second.batch);
            drop(second.permit);

            let mut total = 2usize;
            let mut tail = receivers.drain(1..).collect::<Vec<_>>();
            drop(receivers);

            for (_, _, mut rx) in tail.drain(..) {
                while let Some(res) = rx.recv().await {
                    let item = res.unwrap();
                    let more = item.batch.more;
                    drop(item.batch);
                    drop(item.permit);
                    total += 1;
                    if !more {
                        break;
                    }
                }
            }
            Ok(total)
        },
        producer,
    )
    .await
    .unwrap();

    assert_eq!(consumed, 20);
    assert_eq!(started_subranges.load(Ordering::Acquire), 10);
    assert_eq!(live_batches.load(Ordering::Acquire), 0);
    assert!(peak_live.load(Ordering::Acquire) <= 8);

    let subranges_big: Vec<(Vec<u8>, Vec<u8>)> = (0..6u8)
        .map(|i| (vec![b'a' + i], vec![b'a' + i + 1]))
        .collect();
    let live_big = Arc::new(AtomicUsize::new(0));
    let peak_big = Arc::new(AtomicUsize::new(0));
    let live_big_ref = &live_big;
    let peak_big_ref = &peak_big;

    let (mut rx_big, prod_big) = open_subrange_streams(
        subranges_big,
        2,
        3,
        deadline,
        move |cur, _sub_end| async move {
            let now_live = live_big_ref.fetch_add(1, Ordering::AcqRel) + 1;
            peak_big_ref.fetch_max(now_live, Ordering::AcqRel);
            let more = cur.len() < 8;
            let next = more.then(|| {
                let mut n = cur;
                n.push(0);
                n
            });
            Ok((
                TrackedBatch {
                    more,
                    live_counter: Arc::clone(live_big_ref),
                },
                next,
            ))
        },
    );

    let partial = drive_with_background(
        async {
            let held = rx_big[0].2.recv().await.unwrap().unwrap();
            for _ in 0..32 {
                tokio::task::yield_now().await;
            }
            assert_eq!(live_big.load(Ordering::Acquire), 6);
            assert_eq!(peak_big.load(Ordering::Acquire), 6);
            drop(held);
            Ok(1usize)
        },
        prod_big,
    )
    .await
    .unwrap();
    drop(rx_big);
    assert_eq!(partial, 1);
    assert_eq!(live_big.load(Ordering::Acquire), 0);
    assert!(peak_big.load(Ordering::Acquire) <= 6);
}
