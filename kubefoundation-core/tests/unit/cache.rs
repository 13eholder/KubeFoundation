// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use bytes::Bytes;

use super::cache::{
    CachePrefetch, CacheWritePolicy, CachedMeta, CommitHint, MvccCache, SPECULATIVE_MAX_BYTES,
    VALUE_CACHE_MAX_BYTES,
};
use super::value::{LivePrefetch, Speculation, SpeculativeValue, race_prefetch};
use super::write::{DraftEvent, finalize_and_cache_events};
use crate::Error;
use crate::command::{Event, EventType, KeyValue};
use crate::layout::{CHUNK_SIZE, KeyValueMeta};
use crate::rev::CommitVersion;

fn commit(ver: i64, batch: u16) -> CommitVersion {
    let mut vs = [0u8; 10];
    vs[..8].copy_from_slice(&ver.to_be_bytes());
    vs[8..].copy_from_slice(&batch.to_be_bytes());
    CommitVersion::from_vs10(&vs)
}

fn put_slice(cache: &MvccCache, key: &[u8], commit: CommitVersion, value: &[u8], chunks: u16) {
    cache.record_put_compact(
        Bytes::copy_from_slice(key),
        commit,
        CachedMeta {
            create_rev: 1,
            version: 1,
            lease: 0,
        },
        Bytes::copy_from_slice(value),
        chunks,
    );
}

#[test]
fn test_cache_disabled() {
    let both_off = MvccCache::new(0, 0);
    let key = b"/registry/pods/a";
    let c1 = commit(10, 0);
    both_off.record_commit_hint(
        key,
        CommitHint {
            commit: c1,
            raw_len: 2,
            chunks: 1,
        },
    );
    put_slice(&both_off, key, c1, b"v1", 1);
    assert!(both_off.prefetch(key).is_none());
    assert!(both_off.lookup_value(key, c1, 2, 1).is_none());
    assert!(both_off.lookup_version_kv(key, c1, 10).is_none());

    let hints_only = MvccCache::new(64, 0);
    put_slice(&hints_only, key, c1, b"v1", 1);
    assert_eq!(
        hints_only.prefetch(key),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c1,
            raw_len: 2,
            chunks: 1,
        }))
    );
    assert!(hints_only.lookup_value(key, c1, 2, 1).is_none());
    assert!(hints_only.lookup_version_kv(key, c1, 10).is_none());

    let values_only = MvccCache::new(0, 64 * 1024);
    put_slice(&values_only, key, c1, b"v1", 1);
    assert_eq!(
        values_only.prefetch(key),
        Some(CachePrefetch::Value {
            commit: c1,
            value: Bytes::from_static(b"v1"),
        })
    );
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

    put_slice(&cache, key, c1, b"a", 1);
    assert_eq!(
        cache.lookup_value(key, c1, 1, 1).as_deref(),
        Some(b"a".as_slice())
    );
    assert_eq!(
        cache.prefetch(key),
        Some(CachePrefetch::Value {
            commit: c1,
            value: Bytes::from_static(b"a"),
        })
    );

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
    put_slice(&cache, key, c2, &max_val, max_chunks);
    assert_eq!(
        cache.lookup_value(key, c2, max_val.len() as u32, max_chunks),
        Some(Bytes::from(max_val.clone()))
    );
    assert!(matches!(
        cache.prefetch(key),
        Some(CachePrefetch::Value { commit, .. }) if commit == c2
    ));

    let over_val = vec![0x7b; VALUE_CACHE_MAX_BYTES + 1];
    let over_chunks = over_val.len().div_ceil(CHUNK_SIZE) as u16;
    put_slice(&cache, key, c3, &over_val, over_chunks);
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
    assert!(cache.prefetch(key).is_none());

    put_slice(&cache, key, c3, b"x", 1);
    assert_eq!(
        cache.lookup_value(key, c3, 1, 1).as_deref(),
        Some(b"x".as_slice())
    );
    put_slice(&cache, key, c4, b"", 0);
    assert!(cache.lookup_value(key, c3, 1, 1).is_none());
    assert!(cache.prefetch(key).is_none());

    let key2 = b"/registry/pods/stale";
    put_slice(&cache, key2, c1, b"old", 1);
    assert!(cache.lookup_value(key2, c2, 3, 1).is_none());
    assert!(cache.lookup_value(key2, c1, 3, 1).is_none());

    let key3 = b"/registry/pods/spec";
    let max_spec_chunks = SPECULATIVE_MAX_BYTES.div_ceil(CHUNK_SIZE) as u16;
    cache.record_commit_hint(
        key3,
        CommitHint {
            commit: c1,
            raw_len: SPECULATIVE_MAX_BYTES as u32,
            chunks: max_spec_chunks,
        },
    );
    assert_eq!(
        cache.prefetch(key3),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c1,
            raw_len: SPECULATIVE_MAX_BYTES as u32,
            chunks: max_spec_chunks,
        }))
    );
    let over_spec_len = SPECULATIVE_MAX_BYTES + 1;
    cache.record_commit_hint(
        key3,
        CommitHint {
            commit: c2,
            raw_len: over_spec_len as u32,
            chunks: over_spec_len.div_ceil(CHUNK_SIZE) as u16,
        },
    );
    assert!(cache.prefetch(key3).is_none());
    cache.record_commit_hint(
        key3,
        CommitHint {
            commit: c3,
            raw_len: 0,
            chunks: 0,
        },
    );
    assert!(cache.prefetch(key3).is_none());
    cache.record_commit_hint(
        key3,
        CommitHint {
            commit: c4,
            raw_len: 10,
            chunks: 2,
        },
    );
    assert!(cache.prefetch(key3).is_none());
}

#[test]
fn test_cache_monotonic_order() {
    let cache = MvccCache::new(64, 64 * 1024);
    let hints = MvccCache::new(64, 0);
    let key = b"/registry/pods/order";
    let c1 = commit(10, 0);
    let c2 = commit(20, 0);
    let c3 = commit(30, 0);

    put_slice(&cache, key, c2, b"newer", 1);
    put_slice(&cache, key, c1, b"older", 1);
    assert_eq!(
        cache.lookup_value(key, c2, 5, 1).as_deref(),
        Some(b"newer".as_slice())
    );
    let newer_multi = vec![0xaa; CHUNK_SIZE + 1];
    put_slice(&hints, key, c2, &newer_multi, 2);
    put_slice(&hints, key, c1, b"older", 1);
    assert_eq!(
        hints.prefetch(key),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c2,
            raw_len: newer_multi.len() as u32,
            chunks: 2,
        }))
    );

    cache.record_delete(key, c1);
    assert_eq!(
        cache.lookup_value(key, c2, 5, 1).as_deref(),
        Some(b"newer".as_slice())
    );
    hints.record_delete(key, c1);
    assert_eq!(
        hints.prefetch(key),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c2,
            raw_len: newer_multi.len() as u32,
            chunks: 2,
        }))
    );

    cache.record_delete(key, c2);
    assert!(cache.lookup_value(key, c2, 5, 1).is_none());
    hints.record_delete(key, c2);
    assert!(hints.prefetch(key).is_none());

    put_slice(&cache, key, c3, b"recreated", 1);
    put_slice(&hints, key, c3, b"recreated", 1);
    cache.evict_up_to(key, c2);
    hints.evict_up_to(key, c2);
    assert_eq!(
        cache.lookup_value(key, c3, 9, 1).as_deref(),
        Some(b"recreated".as_slice())
    );
    assert_eq!(
        hints.prefetch(key),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c3,
            raw_len: 9,
            chunks: 1,
        }))
    );
    cache.evict_up_to(key, c3);
    hints.evict_up_to(key, c3);
    assert!(cache.lookup_value(key, c3, 9, 1).is_none());
    assert!(hints.prefetch(key).is_none());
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
    put_slice(&cache, k1, c1, &v_small, 1);
    let v_grow = vec![2u8; 1500];
    put_slice(&cache, k1, c2, &v_grow, 1);
    assert_eq!(
        cache
            .lookup_value(k1, c2, v_grow.len() as u32, 1)
            .as_deref(),
        Some(v_grow.as_slice())
    );

    let v_second = vec![3u8; 1500];
    put_slice(&cache, k2, c2, &v_second, 1);
    let both_present = cache.lookup_value(k1, c2, v_grow.len() as u32, 1).is_some()
        && cache
            .lookup_value(k2, c2, v_second.len() as u32, 1)
            .is_some();
    assert!(!both_present);

    let v_shrink = vec![4u8; 100];
    put_slice(&cache, k2, c3, &v_shrink, 1);
    assert_eq!(
        cache
            .lookup_value(k2, c3, v_shrink.len() as u32, 1)
            .as_deref(),
        Some(v_shrink.as_slice())
    );

    let v_too_big = vec![5u8; budget + 128];
    put_slice(&cache, k2, c4, &v_too_big, 1);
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
        raw_len: 10,
        chunks: 1,
    };
    let dropped = Arc::new(AtomicBool::new(false));
    let mut pending = Some(LivePrefetch::Speculate(Speculation::new(
        hint,
        PendingSpecFuture {
            dropped: Arc::clone(&dropped),
        },
    )));
    let auth_val = race_prefetch(async { Ok::<_, Error>(42u32) }, &mut pending)
        .await
        .unwrap();
    assert_eq!(auth_val, 42);
    assert!(!dropped.load(Ordering::Acquire));
    drop(pending);
    assert!(dropped.load(Ordering::Acquire));

    let mut failed = Some(LivePrefetch::Speculate(Speculation::new(hint, async {
        Err::<SpeculativeValue, Error>(Error::Timeout)
    })));
    let auth_val = race_prefetch(async { Ok::<_, Error>(99u32) }, &mut failed)
        .await
        .unwrap();
    assert_eq!(auth_val, 99);
    let Some(LivePrefetch::Speculate(failed_spec)) = failed else {
        panic!("expected Speculate");
    };
    assert!(matches!(failed_spec.finish().await, Err(Error::Timeout)));

    let mut cached = Some(LivePrefetch::Cached {
        commit: commit(7, 0),
        value: Bytes::from_static(b"cached"),
    });
    let auth_val = race_prefetch(async { Ok::<_, Error>(11u32) }, &mut cached)
        .await
        .unwrap();
    assert_eq!(auth_val, 11);

    let mut none = None;
    let auth_val = race_prefetch(async { Ok::<_, Error>(7u32) }, &mut none)
        .await
        .unwrap();
    assert_eq!(auth_val, 7);
}

#[test]
fn test_cache_version_kv_and_compact_sharing() {
    let cache = MvccCache::new(64, 2 * 1024 * 1024);
    let mut backing = vec![0xab_u8; 64 * 1024];
    let key_bytes = b"/registry/pods/default/agent-pod-01";
    let key_del_bytes = b"/registry/pods/default/agent-pod-02";
    backing[100..100 + key_bytes.len()].copy_from_slice(key_bytes);
    backing[300..300 + key_del_bytes.len()].copy_from_slice(key_del_bytes);
    let pod_len = 24 * 1024;
    for (i, b) in backing[1024..1024 + pod_len].iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    let req_buf = Bytes::from(backing);
    let buf_range = req_buf.as_ptr_range();

    let key_slice = req_buf.slice(100..100 + key_bytes.len());
    let key_del_slice = req_buf.slice(300..300 + key_del_bytes.len());
    let val_slice = req_buf.slice(1024..1024 + pod_len);
    let chunks = pod_len.div_ceil(CHUNK_SIZE) as u16;

    let c2 = commit(20, 0);
    let drafts = vec![
        DraftEvent {
            event: Event {
                kind: EventType::Put,
                kv: KeyValue {
                    key: key_slice.clone(),
                    create_revision: 0,
                    mod_revision: 0,
                    version: 1,
                    value: val_slice,
                    lease: 77,
                },
                prev_kv: Some(KeyValue {
                    key: key_slice.clone(),
                    create_revision: 5,
                    mod_revision: 9,
                    version: 2,
                    value: Bytes::from_static(b"prev"),
                    lease: 0,
                }),
            },
            create_self: true,
            chunks,
        },
        DraftEvent {
            event: Event {
                kind: EventType::Delete,
                kv: KeyValue {
                    key: key_del_slice.clone(),
                    create_revision: 0,
                    mod_revision: 0,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                },
                prev_kv: Some(KeyValue {
                    key: key_del_slice.clone(),
                    create_revision: 3,
                    mod_revision: 8,
                    version: 1,
                    value: Bytes::from_static(b"gone"),
                    lease: 0,
                }),
            },
            create_self: false,
            chunks: 0,
        },
    ];

    put_slice(&cache, key_del_bytes, commit(8, 0), b"gone", 1);
    let (events, _) = finalize_and_cache_events(&cache, c2, 200, drafts);
    assert_eq!(events.len(), 2);

    let put_ev = &events[0];
    assert_eq!(put_ev.kv.create_revision, 200);
    assert_eq!(put_ev.kv.mod_revision, 200);
    assert!(!buf_range.contains(&put_ev.kv.key.as_ptr()));
    assert!(!buf_range.contains(&put_ev.prev_kv.as_ref().unwrap().key.as_ptr()));
    assert!(!buf_range.contains(&put_ev.kv.value.as_ptr()));

    let del_ev = &events[1];
    assert!(!buf_range.contains(&del_ev.kv.key.as_ptr()));
    assert!(!buf_range.contains(&del_ev.prev_kv.as_ref().unwrap().key.as_ptr()));
    assert!(
        cache
            .lookup_value(key_del_bytes, commit(8, 0), 4, 1)
            .is_none()
    );

    let cached = cache
        .lookup_value(key_bytes, c2, pod_len as u32, chunks)
        .unwrap();
    assert_eq!(put_ev.kv.value.as_ptr(), cached.as_ptr());

    assert!(
        cache
            .lookup_version_kv(&key_slice, commit(10, 0), 100)
            .is_none()
    );
    let hit_kv = cache.lookup_version_kv(&key_slice, c2, 200).unwrap();
    assert!(!buf_range.contains(&hit_kv.key.as_ptr()));
    assert_eq!(hit_kv.key.as_ref(), key_bytes);
    assert_eq!(hit_kv.create_revision, 200);
    assert_eq!(hit_kv.mod_revision, 200);
    assert_eq!(hit_kv.version, 1);
    assert_eq!(hit_kv.lease, 77);
    assert_eq!(hit_kv.value.as_ptr(), put_ev.kv.value.as_ptr());

    assert!(
        cache
            .lookup_version_kv(&key_slice, commit(30, 0), 300)
            .is_none()
    );
    assert!(cache.lookup_version_kv(&key_slice, c2, 200).is_none());

    let live_val = Bytes::from(vec![0x33_u8; CHUNK_SIZE + 1024]);
    let live_ptr = live_val.as_ptr();
    let live_chunks = live_val.len().div_ceil(CHUNK_SIZE) as u16;
    let c4 = commit(40, 0);
    let meta = KeyValueMeta {
        commit: c4,
        mod_rev: 400,
        create_rev: 150,
        version: 4,
        raw_len: live_val.len() as u32,
        chunks: live_chunks,
        lease: 9,
    };
    cache.record_live_read(&key_slice, &meta, &live_val, CacheWritePolicy::FillValue);
    let backfilled = cache.lookup_version_kv(key_bytes, c4, 400).unwrap();
    assert_eq!(backfilled.create_revision, 150);
    assert_eq!(backfilled.version, 4);
    assert_eq!(backfilled.lease, 9);
    assert_eq!(backfilled.value.as_ptr(), live_ptr);

    let single_chunk_src = req_buf.slice(0..128);
    let c5 = commit(50, 0);
    let small_meta = KeyValueMeta {
        commit: c5,
        mod_rev: 500,
        create_rev: 150,
        version: 5,
        raw_len: 128,
        chunks: 1,
        lease: 0,
    };
    cache.record_live_read(
        &key_slice,
        &small_meta,
        &single_chunk_src,
        CacheWritePolicy::FillValue,
    );
    let small_cached = cache.lookup_value(key_bytes, c5, 128, 1).unwrap();
    assert!(!buf_range.contains(&small_cached.as_ptr()));
}

#[test]
fn test_cache_write_policy_and_atomic_prefetch() {
    let cache = MvccCache::new(64, 1024);
    let hot = b"/registry/pods/hot";
    let cold = b"/registry/pods/cold";
    let doomed = b"/registry/pods/doomed";
    let c1 = commit(10, 0);
    let c2 = commit(20, 0);

    put_slice(&cache, hot, c1, &[0xaa; 600], 1);
    let prefetched = cache.prefetch(hot);
    assert!(matches!(
        &prefetched,
        Some(CachePrefetch::Value { commit, value }) if *commit == c1 && value.len() == 600
    ));

    let cold_meta = KeyValueMeta {
        commit: c1,
        mod_rev: 100,
        create_rev: 100,
        version: 1,
        raw_len: 800,
        chunks: 1,
        lease: 0,
    };
    cache.record_live_read(
        cold,
        &cold_meta,
        &Bytes::from(vec![0xbb; 800]),
        CacheWritePolicy::HintOnly,
    );
    assert!(cache.lookup_value(cold, c1, 800, 1).is_none());
    assert_eq!(
        cache.prefetch(cold),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c1,
            raw_len: 800,
            chunks: 1,
        }))
    );
    assert!(cache.lookup_value(hot, c1, 600, 1).is_some());

    let hot_newer_meta = KeyValueMeta {
        commit: c2,
        mod_rev: 200,
        create_rev: 100,
        version: 2,
        raw_len: 600,
        chunks: 1,
        lease: 0,
    };
    cache.record_live_read(
        hot,
        &hot_newer_meta,
        &Bytes::from(vec![0xcc; 600]),
        CacheWritePolicy::HintOnly,
    );
    assert!(cache.lookup_value(hot, c1, 600, 1).is_none());
    assert_eq!(
        cache.prefetch(hot),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c2,
            raw_len: 600,
            chunks: 1,
        }))
    );

    let doomed_meta = KeyValueMeta {
        commit: c2,
        mod_rev: 200,
        create_rev: 200,
        version: 1,
        raw_len: 700,
        chunks: 1,
        lease: 5,
    };
    cache.record_live_read(
        doomed,
        &doomed_meta,
        &Bytes::from(vec![0xdd; 700]),
        CacheWritePolicy::EvictOnly,
    );
    assert!(cache.lookup_value(doomed, c2, 700, 1).is_none());
    assert!(cache.prefetch(doomed).is_none());

    put_slice(&cache, doomed, c2, &[0xdd; 700], 1);
    cache.observe_live(doomed, &cold_meta, CacheWritePolicy::EvictOnly);
    assert!(cache.lookup_value(doomed, c2, 700, 1).is_some());
    cache.evict_up_to(doomed, c1);
    assert!(cache.lookup_value(doomed, c2, 700, 1).is_some());
    cache.evict_before(doomed, commit(30, 0));
    assert!(cache.prefetch(doomed).is_none());

    put_slice(&cache, b"evictor-1", c2, &[0xee; 600], 1);
    put_slice(&cache, b"evictor-2", c2, &[0xff; 600], 1);
    let Some(CachePrefetch::Value { commit, value }) = prefetched else {
        panic!("expected held prefetch value");
    };
    assert_eq!(commit, c1);
    assert_eq!(value.len(), 600);
}
