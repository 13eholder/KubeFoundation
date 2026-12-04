use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use bytes::Bytes;

use super::counter::counter_target;
use super::range::{BatchCandidate, SelectedRow, VisibleRecord, select_batch_rows};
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
            b"/registry/pods/",
            Some(b"/registry/pods0"),
            Some(b"/pods/"),
        ),
        (
            b"/registry/pods/default/",
            Some(b"/registry/pods/default0"),
            Some(b"/pods/default/"),
        ),
        (
            b"/registry/apiextensions.k8s.io/customresourcedefinitions/",
            Some(b"/registry/apiextensions.k8s.io/customresourcedefinitions0"),
            Some(b"/apiextensions.k8s.io/customresourcedefinitions/"),
        ),
        (
            b"/registry/apps.example.com/widgets/default/",
            Some(b"/registry/apps.example.com/widgets/default0"),
            Some(b"/apps.example.com/widgets/default/"),
        ),
        (
            b"/registry/services/specs/",
            Some(b"/registry/services/specs0"),
            Some(b"/services/specs/"),
        ),
        (
            b"/registry/services/specs/default/",
            Some(b"/registry/services/specs/default0"),
            Some(b"/services/specs/default/"),
        ),
        (
            b"/registry/services/endpoints/kube-system/",
            Some(b"/registry/services/endpoints/kube-system0"),
            Some(b"/services/endpoints/kube-system/"),
        ),
        (
            b"/registry/services/",
            Some(b"/registry/services0"),
            Some(b"/services/"),
        ),
        (b"/registry//", Some(b"/registry/0"), Some(b"//")),
        (
            b"/registry/pods//default/",
            Some(b"/registry/pods//default0"),
            Some(b"/pods//default/"),
        ),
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

    let pods = KeySpan::Range {
        start: Bytes::from_static(b"/registry/pods/"),
        end: Bytes::from_static(b"/registry/pods0"),
    };
    assert!(counter_target(&pods, 1).is_none());
    assert_eq!(counter_target(&pods, 0), Some(b"/pods/".as_slice()));

    let root = KeySpan::Range {
        start: Bytes::from_static(b"/registry/"),
        end: Bytes::from_static(b"/registry0"),
    };
    assert_eq!(counter_target(&root, 0), Some(b"/".as_slice()));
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
