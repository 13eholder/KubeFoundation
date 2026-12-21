// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::cache::{
    CachePrefetch, CacheWritePolicy, CachedMeta, CommitHint, MvccCache, SPECULATIVE_MAX_BYTES,
    VALUE_CACHE_MAX_BYTES,
};
use super::value::{LivePrefetch, Speculation, race_prefetch};
use super::write::finalize_and_cache_events;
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

fn put_slice(cache: &MvccCache, key: &[u8], commit: CommitVersion, value: &[u8]) {
    cache.record_put_compact(
        Bytes::copy_from_slice(key),
        commit,
        CachedMeta {
            create_rev: 1,
            version: 1,
            lease: 0,
        },
        Bytes::copy_from_slice(value),
    );
}

fn meta(version: i64, len: usize) -> KeyValueMeta {
    KeyValueMeta {
        commit: commit(version, 0),
        mod_rev: version,
        create_rev: 1,
        version,
        raw_len: len as u32,
        chunks: len.div_ceil(CHUNK_SIZE) as u16,
        lease: 9,
    }
}

#[test]
fn test_cache_prefetch_budget() {
    let key = b"/registry/pods/a";
    let cache = MvccCache::new(1, 64);
    let c1 = commit(10, 0);

    put_slice(&cache, key, c1, &[0; 65]);

    assert_eq!(
        cache.prefetch(key),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: c1,
            raw_len: 65,
        }))
    );
    assert!(cache.lookup_value(key, c1, 65).is_none());
    assert!(cache.lookup_version_kv(key, c1, 10).is_none());
}

#[test]
fn test_cache_prefetch_after_shrink() {
    let key = b"/registry/pods/a";
    let cache = MvccCache::new(1, 64);
    put_slice(&cache, key, commit(10, 0), &[0; 65]);
    let c2 = commit(11, 0);

    put_slice(&cache, key, c2, b"v");

    assert_eq!(
        cache.prefetch(key),
        Some(CachePrefetch::Value {
            commit: c2,
            value: Bytes::from_static(b"v"),
        })
    );
    assert_eq!(cache.value_cache_bytes(), (key.len() + 1) as u64);
}

#[test]
fn test_cache_mismatched_lookup() {
    let key = b"key";
    for (version, len, retained) in [(1, 1, true), (2, 2, false), (3, 1, false)] {
        let cache = MvccCache::new(64, 1024);
        put_slice(&cache, key, commit(2, 0), b"a");

        let result = cache.lookup_value(key, commit(version, 0), len);

        assert!(result.is_none(), "version {version}, len {len}");
        assert_eq!(
            cache.lookup_value(key, commit(2, 0), 1).is_some(),
            retained,
            "version {version}, len {len}"
        );
    }
}

#[test]
fn test_cache_value_bounds() {
    let key = b"key";
    for len in [0, VALUE_CACHE_MAX_BYTES, VALUE_CACHE_MAX_BYTES + 1] {
        let cache = MvccCache::new(64, 1024 * 1024);
        let value = vec![0x5a; len];
        put_slice(&cache, key, commit(1, 0), b"old");
        let next = commit(2, 0);

        put_slice(&cache, key, next, &value);

        assert!(cache.lookup_value(key, commit(1, 0), 3).is_none());
        if len == VALUE_CACHE_MAX_BYTES {
            assert_eq!(
                cache.lookup_value(key, next, len as u32).as_deref(),
                Some(value.as_slice())
            );
            assert_eq!(
                cache.prefetch(key),
                Some(CachePrefetch::Value {
                    commit: next,
                    value: Bytes::from(value)
                })
            );
        } else {
            assert!(cache.lookup_value(key, next, len as u32).is_none());
            assert!(cache.prefetch(key).is_none());
        }
    }
}

#[test]
fn test_cache_speculation_bounds() {
    let key = b"key";
    for (len, eligible) in [
        (0, false),
        (SPECULATIVE_MAX_BYTES, true),
        (SPECULATIVE_MAX_BYTES + 1, false),
    ] {
        let cache = MvccCache::new(64, 1);
        put_slice(&cache, key, commit(1, 0), b"old");
        let hint = CommitHint {
            commit: commit(2, 0),
            raw_len: len as u32,
        };

        cache.record_commit_hint(key, hint);

        assert_eq!(
            cache.prefetch(key),
            eligible.then_some(CachePrefetch::Speculate(hint)),
            "len {len}"
        );
    }
}

#[test]
fn test_cache_stale_writes() {
    let key = b"key";
    let current = commit(20, 0);
    let older = commit(10, 0);
    for (budget, expected) in [
        (
            64,
            CachePrefetch::Value {
                commit: current,
                value: Bytes::from_static(b"newer"),
            },
        ),
        (
            1,
            CachePrefetch::Speculate(CommitHint {
                commit: current,
                raw_len: 5,
            }),
        ),
    ] {
        let cache = MvccCache::new(64, budget);
        put_slice(&cache, key, current, b"newer");

        put_slice(&cache, key, older, b"older");
        let after_put = cache.prefetch(key);
        cache.record_delete(key, older);
        let after_delete = cache.prefetch(key);
        cache.record_delete(key, current);

        assert_eq!(after_put.as_ref(), Some(&expected));
        assert_eq!(after_delete.as_ref(), Some(&expected));
        assert!(cache.prefetch(key).is_none());
    }
}

#[test]
fn test_cache_eviction_after_recreation() {
    let recreated = commit(3, 0);
    for (budget, expected) in [
        (
            1,
            CachePrefetch::Speculate(CommitHint {
                commit: recreated,
                raw_len: 9,
            }),
        ),
        (
            64,
            CachePrefetch::Value {
                commit: recreated,
                value: Bytes::from_static(b"recreated"),
            },
        ),
    ] {
        let key = b"key";
        let cache = MvccCache::new(64, budget);
        cache.record_delete(key, commit(2, 0));
        put_slice(&cache, key, recreated, b"recreated");

        cache.evict_up_to(key, commit(2, 0));
        let after_old_delete = cache.prefetch(key);
        cache.evict_up_to(key, commit(3, 0));

        assert_eq!(after_old_delete, Some(expected));
        assert!(cache.prefetch(key).is_none());
    }
}

#[test]
fn test_cache_replacement_cost() {
    for (initial, replacement) in [(512, 1500), (1500, 100)] {
        let cache = MvccCache::new(64, 2048);
        let key = b"k1";
        let value = vec![2; replacement];
        put_slice(&cache, key, commit(1, 0), &vec![1; initial]);

        put_slice(&cache, key, commit(2, 0), &value);

        assert_eq!(
            cache
                .lookup_value(key, commit(2, 0), replacement as u32)
                .as_deref(),
            Some(value.as_slice())
        );
        assert_eq!(cache.value_cache_bytes(), (key.len() + replacement) as u64);
    }
}

#[test]
fn test_cache_budget_eviction() {
    let cache = MvccCache::new(64, 2048);
    let current = commit(2, 0);
    put_slice(&cache, b"k1", current, &[1; 1500]);

    put_slice(&cache, b"k2", current, &[2; 1500]);

    let first = cache.lookup_value(b"k1", current, 1500);
    let second = cache.lookup_value(b"k2", current, 1500);
    assert_ne!(first.is_some(), second.is_some());
    assert!(cache.value_cache_bytes() <= 2048);
}

#[test]
fn test_cache_oversized_replacement() {
    let cache = MvccCache::new(64, 2048);
    let key = b"k2";
    put_slice(&cache, key, commit(3, 0), &[1; 100]);

    put_slice(&cache, key, commit(4, 0), &[2; 2176]);

    assert!(cache.lookup_value(key, commit(3, 0), 100).is_none());
    assert!(cache.lookup_value(key, commit(4, 0), 2176).is_none());
}

fn hint() -> CommitHint {
    CommitHint {
        commit: commit(7, 0),
        raw_len: 10,
    }
}

#[tokio::test(start_paused = true)]
async fn test_speculative_read_in_flight() {
    let (started, reading) = oneshot::channel();
    let (hold, mut cancelled) = oneshot::channel::<()>();
    let mut prefetch = Some(LivePrefetch::Speculate(Speculation::new(
        hint(),
        async move {
            let _hold = hold;
            started.send(()).unwrap();
            std::future::pending().await
        },
    )));
    let authoritative = async {
        reading.await.unwrap();
        Ok(42)
    };

    let result = timeout(
        Duration::from_secs(1),
        race_prefetch(authoritative, &mut prefetch),
    )
    .await
    .unwrap();

    assert_eq!(result.unwrap(), 42);
    assert!(futures::poll!(&mut cancelled).is_pending());
    drop(prefetch);
    assert!(matches!(
        futures::poll!(&mut cancelled),
        std::task::Poll::Ready(Err(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn test_speculative_error_deferred_until_hit() {
    let (started, reading) = oneshot::channel();
    let mut prefetch = Some(LivePrefetch::Speculate(Speculation::new(
        hint(),
        async move {
            started.send(()).unwrap();
            Err(Error::Timeout)
        },
    )));
    let authoritative = async {
        reading.await.unwrap();
        Ok(99)
    };

    let result = timeout(
        Duration::from_secs(1),
        race_prefetch(authoritative, &mut prefetch),
    )
    .await
    .unwrap();
    let Some(LivePrefetch::Speculate(spec)) = prefetch else {
        panic!("missing speculative result")
    };
    let speculative = spec.finish().await;

    assert_eq!(result.unwrap(), 99);
    assert!(matches!(speculative, Err(Error::Timeout)));
}

fn kv(key: Bytes, value: Bytes, version: i64) -> KeyValue {
    KeyValue {
        key,
        create_revision: 0,
        mod_revision: 0,
        version,
        value,
        lease: 0,
    }
}

#[test]
fn test_finalized_creation_releases_request_buffer() {
    let cache = MvccCache::new(64, 64 * 1024);
    let source: Arc<[u8]> = vec![0xab; 64 * 1024].into();
    let owner = Arc::downgrade(&source);
    let request = Bytes::from_owner(source);
    let key = request.slice(..16);
    let value = request.slice(1024..1024 + 24 * 1024);
    let mut events = [Event {
        kind: EventType::Put,
        kv: KeyValue {
            lease: 77,
            ..kv(key, value, 1)
        },
        prev_kv: None,
    }];
    drop(request);
    let c = commit(20, 0);

    finalize_and_cache_events(&cache, c, 200, &mut events);

    let expected = KeyValue {
        key: Bytes::from(vec![0xab; 16]),
        value: Bytes::from(vec![0xab; 24 * 1024]),
        mod_revision: 200,
        create_revision: 200,
        version: 1,
        lease: 77,
    };
    assert!(owner.upgrade().is_none());
    assert_eq!(events[0].kv, expected);
    assert_eq!(
        cache.lookup_version_kv(&expected.key, c, 200).unwrap(),
        expected
    );
}

fn request_key(key: &[u8]) -> (Bytes, Weak<[u8]>) {
    let mut buffer = vec![0; 64 * 1024];
    buffer[..key.len()].copy_from_slice(key);
    let source: Arc<[u8]> = buffer.into();
    let owner = Arc::downgrade(&source);
    (Bytes::from_owner(source).slice(..key.len()), owner)
}

#[test]
fn test_finalized_update_preserves_history() {
    let cache = MvccCache::new(64, 1024);
    let key = Bytes::from_static(b"pod");
    let prev = KeyValue {
        create_revision: 5,
        mod_revision: 9,
        ..kv(key.clone(), Bytes::from_static(b"prev"), 2)
    };
    let (input, owner) = request_key(&key);
    let mut events = [Event {
        kind: EventType::Put,
        kv: KeyValue {
            create_revision: 5,
            ..kv(input.clone(), Bytes::from_static(b"updated"), 3)
        },
        prev_kv: Some(KeyValue {
            key: input,
            ..prev.clone()
        }),
    }];

    finalize_and_cache_events(&cache, commit(20, 0), 20, &mut events);

    let expected = KeyValue {
        create_revision: 5,
        mod_revision: 20,
        ..kv(key.clone(), Bytes::from_static(b"updated"), 3)
    };
    assert!(owner.upgrade().is_none());
    assert_eq!(events[0].prev_kv.as_ref(), Some(&prev));
    assert_eq!(events[0].kv, expected);
    assert_eq!(
        cache.lookup_version_kv(&key, commit(20, 0), 20).unwrap(),
        expected
    );
}

#[test]
fn test_finalized_delete() {
    let cache = MvccCache::new(64, 1024);
    let key = Bytes::from_static(b"pod");
    let prev = KeyValue {
        create_revision: 8,
        mod_revision: 8,
        ..kv(key.clone(), Bytes::from_static(b"gone"), 1)
    };
    put_slice(&cache, &key, commit(8, 0), b"gone");
    let (input, owner) = request_key(&key);
    let mut events = [Event {
        kind: EventType::Delete,
        kv: kv(input.clone(), Bytes::new(), 0),
        prev_kv: Some(KeyValue {
            key: input,
            ..prev.clone()
        }),
    }];

    finalize_and_cache_events(&cache, commit(20, 0), 20, &mut events);

    assert!(owner.upgrade().is_none());
    assert_eq!(
        events[0].kv,
        KeyValue {
            mod_revision: 20,
            ..kv(key.clone(), Bytes::new(), 0)
        }
    );
    assert_eq!(events[0].prev_kv.as_ref(), Some(&prev));
    assert!(cache.prefetch(&key).is_none());
}

#[test]
fn test_cache_version_mismatch() {
    let key = b"key";
    for (version, retained) in [(10, true), (30, false)] {
        let cache = MvccCache::new(64, 1024);
        put_slice(&cache, key, commit(20, 0), b"current");

        let result = cache.lookup_version_kv(key, commit(version, 0), version);

        assert!(result.is_none());
        assert_eq!(
            cache.lookup_version_kv(key, commit(20, 0), 20).is_some(),
            retained
        );
    }
}

#[test]
fn test_live_read_backfill() {
    let key = b"pod";
    for len in [128, CHUNK_SIZE + 1024] {
        let cache = MvccCache::new(64, 1024 * 1024);
        let source: Arc<[u8]> = vec![0x33; 128 * 1024].into();
        let owner = Arc::downgrade(&source);
        let value = Bytes::from_owner(source).slice(..len);
        let meta = meta(4, len);

        cache.record_live_read(key, &meta, &value, CacheWritePolicy::FillValue);
        drop(value);

        if len <= CHUNK_SIZE {
            assert!(owner.upgrade().is_none());
        }
        let hit = cache.lookup_version_kv(key, meta.commit, 4).unwrap();
        assert_eq!(
            hit,
            KeyValue {
                key: Bytes::from_static(key),
                value: Bytes::from(vec![0x33; len]),
                create_revision: 1,
                mod_revision: 4,
                version: 4,
                lease: 9
            }
        );
    }
}

#[test]
fn test_hint_only_preserves_hot_value() {
    let cache = MvccCache::new(64, 1024);
    let hot = b"hot";
    let cold = b"cold";
    put_slice(&cache, hot, commit(1, 0), &[0xaa; 600]);

    cache.record_live_read(
        cold,
        &meta(1, 800),
        &Bytes::from(vec![0xbb; 800]),
        CacheWritePolicy::HintOnly,
    );

    assert!(cache.lookup_value(cold, commit(1, 0), 800).is_none());
    assert_eq!(
        cache.prefetch(cold),
        Some(CachePrefetch::Speculate(CommitHint {
            commit: commit(1, 0),
            raw_len: 800
        }))
    );
    assert!(cache.lookup_value(hot, commit(1, 0), 600).is_some());
}

#[test]
fn test_newer_read_invalidates_stale_value() {
    let key = b"key";
    for (policy, expected) in [
        (
            CacheWritePolicy::HintOnly,
            Some(CachePrefetch::Speculate(CommitHint {
                commit: commit(2, 0),
                raw_len: 600,
            })),
        ),
        (CacheWritePolicy::EvictOnly, None),
    ] {
        let cache = MvccCache::new(64, 1024);
        put_slice(&cache, key, commit(1, 0), &[0xaa; 600]);

        cache.record_live_read(key, &meta(2, 600), &Bytes::from(vec![0xcc; 600]), policy);

        assert!(cache.lookup_value(key, commit(1, 0), 600).is_none());
        assert_eq!(cache.prefetch(key), expected);
    }
}

#[test]
fn test_evict_only_preserves_current_and_newer_values() {
    let key = b"key";
    for version in [1, 2] {
        let cache = MvccCache::new(64, 1024);
        put_slice(&cache, key, commit(2, 0), b"new");

        cache.observe_live(key, &meta(version, 3), CacheWritePolicy::EvictOnly);

        assert_eq!(
            cache.lookup_value(key, commit(2, 0), 3).as_deref(),
            Some(&b"new"[..])
        );
    }
}

#[test]
fn test_prefetched_value_after_eviction() {
    let key = b"key";
    for (version, len, expected) in [(1, 3, Some(&b"old"[..])), (2, 3, None), (1, 4, None)] {
        let cache = MvccCache::new(64, 1024);
        put_slice(&cache, key, commit(1, 0), b"old");
        let Some(CachePrefetch::Value { commit, value }) = cache.prefetch(key) else {
            panic!("expected value")
        };
        cache.evict_up_to(key, commit);

        let result = cache.cached_live_value(
            key,
            &meta(version, len),
            CacheWritePolicy::EvictOnly,
            Some((commit, value)),
        );

        assert_eq!(result.as_deref(), expected, "version {version}, len {len}");
    }
}
