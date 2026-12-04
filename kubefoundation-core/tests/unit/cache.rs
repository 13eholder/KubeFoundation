use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use super::cache::{CommitHint, MvccCache, SPECULATIVE_MAX_CHUNKS, VALUE_CACHE_MAX_BYTES};
use super::drive_with_speculative;
use super::value::SpeculativeValue;
use crate::Error;
use crate::layout::CHUNK_SIZE;
use crate::rev::CommitVersion;

fn commit(ver: i64, batch: u16) -> CommitVersion {
    let mut vs = [0u8; 10];
    vs[..8].copy_from_slice(&ver.to_be_bytes());
    vs[8..].copy_from_slice(&batch.to_be_bytes());
    CommitVersion::from_vs10(&vs)
}

#[test]
fn test_cache_disabled() {
    let both_off = MvccCache::new(0, 0);
    let key = b"/registry/pods/a";
    let c1 = commit(10, 0);
    both_off.record_put(key, c1, b"v1", 1);
    assert!(both_off.speculative_hint(key).is_none());
    assert!(both_off.lookup_value(key, c1, 2, 1).is_none());

    let hints_only = MvccCache::new(64, 0);
    hints_only.record_put(key, c1, b"v1", 1);
    assert_eq!(
        hints_only.speculative_hint(key),
        Some(CommitHint {
            commit: c1,
            chunks: 1,
        })
    );
    assert!(hints_only.lookup_value(key, c1, 2, 1).is_none());

    let values_only = MvccCache::new(0, 64 * 1024);
    values_only.record_put(key, c1, b"v1", 1);
    assert!(values_only.speculative_hint(key).is_none());
    assert_eq!(
        values_only.lookup_value(key, c1, 2, 1).as_deref(),
        Some(b"v1".as_slice())
    );
}

#[test]
fn test_cache_bounds() {
    let cache = MvccCache::new(64, 1024 * 1024);
    let key = b"/registry/pods/bound";
    let c1 = commit(1, 0);
    let c2 = commit(2, 0);
    let c3 = commit(3, 0);
    let c4 = commit(4, 0);

    cache.record_put(key, c1, b"a", 1);
    assert_eq!(
        cache.lookup_value(key, c1, 1, 1).as_deref(),
        Some(b"a".as_slice())
    );
    assert!(cache.speculative_hint(key).is_none());

    assert!(cache.lookup_value(key, c1, 0, 0).is_none());
    assert!(cache.lookup_value(key, c1, 0, 1).is_none());
    assert!(cache.lookup_value(key, c1, 1, 0).is_none());
    assert!(cache.lookup_value(key, c1, 1, 2).is_none());
    assert!(cache.lookup_value(key, commit(0, 1), 1, 1).is_none());
    assert_eq!(
        cache.lookup_value(key, c1, 1, 1).as_deref(),
        Some(b"a".as_slice())
    );

    let max_val = vec![0x5a; VALUE_CACHE_MAX_BYTES];
    let max_chunks = max_val.len().div_ceil(CHUNK_SIZE) as u16;
    cache.record_put(key, c2, &max_val, max_chunks);
    assert_eq!(
        cache.lookup_value(key, c2, max_val.len() as u32, max_chunks),
        Some(bytes::Bytes::from(max_val.clone()))
    );
    assert!(cache.speculative_hint(key).is_none());

    let over_val = vec![0x7b; VALUE_CACHE_MAX_BYTES + 1];
    let over_chunks = over_val.len().div_ceil(CHUNK_SIZE) as u16;
    cache.record_put(key, c3, &over_val, over_chunks);
    assert!(
        cache
            .lookup_value(key, c2, max_val.len() as u32, max_chunks)
            .is_none()
    );
    assert!(
        cache
            .lookup_value(key, c3, over_val.len() as u32, over_chunks)
            .is_none()
    );
    assert!(cache.speculative_hint(key).is_none());

    cache.record_put(key, c3, b"x", 1);
    assert_eq!(
        cache.lookup_value(key, c3, 1, 1).as_deref(),
        Some(b"x".as_slice())
    );
    cache.record_put(key, c4, b"", 0);
    assert!(cache.lookup_value(key, c3, 1, 1).is_none());
    assert!(cache.speculative_hint(key).is_none());

    let key2 = b"/registry/pods/stale";
    cache.record_put(key2, c1, b"old", 1);
    assert!(cache.lookup_value(key2, c2, 3, 1).is_none());
    assert!(cache.lookup_value(key2, c1, 3, 1).is_none());

    let key3 = b"/registry/pods/spec";
    cache.record_commit_hint(
        key3,
        CommitHint {
            commit: c1,
            chunks: SPECULATIVE_MAX_CHUNKS,
        },
    );
    assert_eq!(
        cache.speculative_hint(key3),
        Some(CommitHint {
            commit: c1,
            chunks: SPECULATIVE_MAX_CHUNKS,
        })
    );
    cache.record_commit_hint(
        key3,
        CommitHint {
            commit: c2,
            chunks: SPECULATIVE_MAX_CHUNKS + 1,
        },
    );
    assert!(cache.speculative_hint(key3).is_none());
    cache.record_commit_hint(
        key3,
        CommitHint {
            commit: c3,
            chunks: 0,
        },
    );
    assert!(cache.speculative_hint(key3).is_none());
}

#[test]
fn test_cache_monotonic_order() {
    let cache = MvccCache::new(64, 64 * 1024);
    let hints = MvccCache::new(64, 0);
    let key = b"/registry/pods/order";
    let c1 = commit(10, 0);
    let c2 = commit(20, 0);
    let c3 = commit(30, 0);

    cache.record_put(key, c2, b"newer", 1);
    cache.record_put(key, c1, b"older", 1);
    assert_eq!(
        cache.lookup_value(key, c2, 5, 1).as_deref(),
        Some(b"newer".as_slice())
    );
    hints.record_put(key, c2, b"newer", 2);
    hints.record_put(key, c1, b"older", 1);
    assert_eq!(
        hints.speculative_hint(key),
        Some(CommitHint {
            commit: c2,
            chunks: 2,
        })
    );

    cache.record_delete(key, c1);
    assert_eq!(
        cache.lookup_value(key, c2, 5, 1).as_deref(),
        Some(b"newer".as_slice())
    );
    hints.record_delete(key, c1);
    assert_eq!(
        hints.speculative_hint(key),
        Some(CommitHint {
            commit: c2,
            chunks: 2,
        })
    );

    cache.record_delete(key, c2);
    assert!(cache.lookup_value(key, c2, 5, 1).is_none());
    hints.record_delete(key, c2);
    assert!(hints.speculative_hint(key).is_none());

    cache.record_put(key, c3, b"recreated", 1);
    hints.record_put(key, c3, b"recreated", 1);
    cache.evict_up_to(key, c2);
    hints.evict_up_to(key, c2);
    assert_eq!(
        cache.lookup_value(key, c3, 9, 1).as_deref(),
        Some(b"recreated".as_slice())
    );
    assert_eq!(
        hints.speculative_hint(key),
        Some(CommitHint {
            commit: c3,
            chunks: 1,
        })
    );
    cache.evict_up_to(key, c3);
    hints.evict_up_to(key, c3);
    assert!(cache.lookup_value(key, c3, 9, 1).is_none());
    assert!(hints.speculative_hint(key).is_none());
}

#[test]
fn test_cache_budget_eviction() {
    let budget = 2048usize;
    let cache = MvccCache::new(64, budget);
    let k1 = b"k1";
    let k2 = b"k2";
    let c1 = commit(1, 0);
    let c2 = commit(2, 0);
    let c3 = commit(3, 0);
    let c4 = commit(4, 0);

    let v_small = vec![1u8; 512];
    cache.record_put(k1, c1, &v_small, 1);
    let v_grow = vec![2u8; 1500];
    cache.record_put(k1, c2, &v_grow, 1);
    assert_eq!(
        cache
            .lookup_value(k1, c2, v_grow.len() as u32, 1)
            .as_deref(),
        Some(v_grow.as_slice())
    );

    let v_second = vec![3u8; 1500];
    cache.record_put(k2, c2, &v_second, 1);
    let both_present = cache.lookup_value(k1, c2, v_grow.len() as u32, 1).is_some()
        && cache
            .lookup_value(k2, c2, v_second.len() as u32, 1)
            .is_some();
    assert!(!both_present);

    let v_shrink = vec![4u8; 100];
    cache.record_put(k2, c3, &v_shrink, 1);
    assert_eq!(
        cache
            .lookup_value(k2, c3, v_shrink.len() as u32, 1)
            .as_deref(),
        Some(v_shrink.as_slice())
    );

    let v_too_big = vec![5u8; budget + 128];
    cache.record_put(k2, c4, &v_too_big, 1);
    assert!(
        cache
            .lookup_value(k2, c3, v_shrink.len() as u32, 1)
            .is_none()
    );
    assert!(
        cache
            .lookup_value(k2, c4, v_too_big.len() as u32, 1)
            .is_none()
    );
}

struct PendingSpecFuture {
    dropped: Arc<AtomicBool>,
}

impl Future for PendingSpecFuture {
    type Output = Result<SpeculativeValue, Error>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Pending
    }
}

impl Drop for PendingSpecFuture {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn test_speculative_discard_and_error() {
    let hint = CommitHint {
        commit: commit(7, 0),
        chunks: 1,
    };
    let dropped = Arc::new(AtomicBool::new(false));
    let spec_slot = std::pin::pin!(Some(PendingSpecFuture {
        dropped: Arc::clone(&dropped),
    }));
    let (auth_val, pending) =
        drive_with_speculative(async { Ok::<_, Error>(42u32) }, Some(hint), spec_slot)
            .await
            .unwrap();
    assert_eq!(auth_val, 42);
    assert!(!dropped.load(Ordering::Acquire));
    pending.unwrap().discard("discard");
    assert!(dropped.load(Ordering::Acquire));

    let err_slot = std::pin::pin!(Some(async {
        Err::<SpeculativeValue, Error>(Error::Timeout)
    }));
    let (auth_val, pending) =
        drive_with_speculative(async { Ok::<_, Error>(99u32) }, Some(hint), err_slot)
            .await
            .unwrap();
    assert_eq!(auth_val, 99);
    pending.unwrap().discard("discard");

    let err_slot2 = std::pin::pin!(Some(async {
        Err::<SpeculativeValue, Error>(Error::Timeout)
    }));
    let (_, pending2) =
        drive_with_speculative(async { Ok::<_, Error>(99u32) }, Some(hint), err_slot2)
            .await
            .unwrap();
    assert!(matches!(
        pending2.unwrap().finish().await,
        Err(Error::Timeout)
    ));
}
