// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use quick_cache::sync::{Cache, DefaultLifecycle, EntryAction, EntryResult};
use quick_cache::{DefaultHashBuilder, OptionsBuilder, Weighter};

use crate::command::KeyValue;
use crate::layout::{CHUNK_SIZE, KeyValueMeta};
use crate::metrics::record_value_cache_lookup;
use crate::rev::CommitVersion;

pub(super) const SPECULATIVE_MAX_BYTES: usize = 128 * 1024;
pub(super) const VALUE_CACHE_MAX_BYTES: usize = 256 * 1024;
const VALUE_CACHE_ESTIMATED_ENTRY_BYTES: usize = 32 * 1024;
const VALUE_CACHE_MAX_SHARDS: usize = 64;
const VALUE_CACHE_MIN_SHARD_BYTES: usize = VALUE_CACHE_MAX_BYTES * 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CacheWritePolicy {
    FillValue,
    HintOnly,
    EvictOnly,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CachePrefetch {
    Value { commit: CommitVersion, value: Bytes },
    Speculate(CommitHint),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CommitHint {
    pub(super) commit: CommitVersion,
    pub(super) raw_len: u32,
    pub(super) chunks: u16,
}

impl CommitHint {
    pub(super) fn from_meta(meta: &KeyValueMeta) -> Self {
        Self {
            commit: meta.commit,
            raw_len: meta.raw_len,
            chunks: meta.chunks,
        }
    }

    pub(super) fn can_speculate(self) -> bool {
        let len = self.raw_len as usize;
        self.chunks > 0
            && len > 0
            && len <= SPECULATIVE_MAX_BYTES
            && (self.chunks as usize) == len.div_ceil(CHUNK_SIZE)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CachedMeta {
    pub(super) create_rev: i64,
    pub(super) version: i64,
    pub(super) lease: i64,
}

impl CachedMeta {
    pub(super) fn from_kv_meta(meta: &KeyValueMeta) -> Self {
        Self {
            create_rev: meta.create_rev,
            version: meta.version,
            lease: meta.lease,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CachedValue {
    commit: CommitVersion,
    meta: CachedMeta,
    value: Bytes,
}

#[derive(Clone, Default)]
struct ValueWeighter;

impl Weighter<Bytes, CachedValue> for ValueWeighter {
    fn weight(&self, key: &Bytes, val: &CachedValue) -> u64 {
        key.len().saturating_add(val.value.len()).max(1) as u64
    }
}

pub(super) struct MvccCache {
    commit_hints: Option<Cache<Bytes, CommitHint>>,
    value_cache: Option<Cache<Bytes, CachedValue, ValueWeighter>>,
}

impl MvccCache {
    pub(super) fn new(commit_entries: usize, value_bytes: usize) -> Self {
        Self {
            commit_hints: (commit_entries > 0).then(|| Cache::new(commit_entries)),
            value_cache: (value_bytes > 0).then(|| {
                let estimated_items = (value_bytes / VALUE_CACHE_ESTIMATED_ENTRY_BYTES).max(1);
                let max_shards =
                    (value_bytes / VALUE_CACHE_MIN_SHARD_BYTES).clamp(1, VALUE_CACHE_MAX_SHARDS);
                let shards = 1usize << (usize::BITS - 1 - max_shards.leading_zeros());
                let options = OptionsBuilder::new()
                    .shards(shards)
                    .estimated_items_capacity(estimated_items)
                    .weight_capacity(value_bytes as u64)
                    .build()
                    .expect("valid value cache options");
                Cache::with_options(
                    options,
                    ValueWeighter,
                    DefaultHashBuilder::default(),
                    DefaultLifecycle::default(),
                )
            }),
        }
    }

    pub(super) fn value_cache_bytes(&self) -> u64 {
        self.value_cache.as_ref().map_or(0, Cache::weight)
    }

    pub(super) fn prefetch(&self, key: &[u8]) -> Option<CachePrefetch> {
        let hint = self.commit_hints.as_ref().and_then(|hints| hints.get(key));
        if let Some(values) = &self.value_cache
            && let Some(entry) = values.get(key)
        {
            if hint.is_none_or(|h| entry.commit >= h.commit) {
                return Some(CachePrefetch::Value {
                    commit: entry.commit,
                    value: entry.value,
                });
            }
            let min_commit = hint.expect("checked Some").commit;
            values.remove_if(key, |cur| cur.commit < min_commit);
        }
        let hint = hint?;
        hint.can_speculate()
            .then_some(CachePrefetch::Speculate(hint))
    }

    pub(super) fn lookup_value(
        &self,
        key: &[u8],
        commit: CommitVersion,
        raw_len: u32,
        chunks: u16,
    ) -> Option<Bytes> {
        let values = self.value_cache.as_ref()?;
        let len = raw_len as usize;
        if chunks == 0 || len == 0 || (chunks as usize) != len.div_ceil(CHUNK_SIZE) {
            return None;
        }
        let Some(entry) = values.get(key) else {
            record_value_cache_lookup(false);
            return None;
        };
        self.validate_cached(key, commit, len, entry.commit, entry.value)
    }

    fn validate_cached(
        &self,
        key: &[u8],
        commit: CommitVersion,
        len: usize,
        cached: CommitVersion,
        value: Bytes,
    ) -> Option<Bytes> {
        let hit = cached == commit && value.len() == len;
        record_value_cache_lookup(hit);
        if !hit && cached <= commit {
            self.evict_stale_value(key, cached);
        }
        hit.then_some(value)
    }

    pub(super) fn cached_live_value(
        &self,
        key: &[u8],
        meta: &KeyValueMeta,
        policy: CacheWritePolicy,
        held: Option<(CommitVersion, Bytes)>,
    ) -> Option<Bytes> {
        let value = if meta.raw_len == 0 {
            Bytes::new()
        } else if let Some((commit, value)) = held {
            self.validate_cached(key, meta.commit, meta.raw_len as usize, commit, value)?
        } else {
            self.lookup_value(key, meta.commit, meta.raw_len, meta.chunks)?
        };
        self.observe_live(key, meta, policy);
        Some(value)
    }

    pub(super) fn lookup_version_kv(
        &self,
        key: &[u8],
        commit: CommitVersion,
        mod_rev: i64,
    ) -> Option<KeyValue> {
        let values = self.value_cache.as_ref()?;
        let Some(entry) = values.get(key) else {
            record_value_cache_lookup(false);
            return None;
        };
        if entry.commit == commit {
            record_value_cache_lookup(true);
            return Some(KeyValue {
                key: Bytes::copy_from_slice(key),
                value: entry.value,
                create_revision: entry.meta.create_rev,
                mod_revision: mod_rev,
                version: entry.meta.version,
                lease: entry.meta.lease,
            });
        }
        if entry.commit < commit {
            values.remove_if(key, |cur| cur.commit < commit);
        }
        record_value_cache_lookup(false);
        None
    }

    fn should_upsert_hint(hints: &Cache<Bytes, CommitHint>, key: &[u8], hint: CommitHint) -> bool {
        if !hint.can_speculate() {
            hints.remove_if(key, |cur| cur.commit <= hint.commit);
            return false;
        }
        !hints
            .peek(key)
            .is_some_and(|cur| cur.commit > hint.commit || cur == hint)
    }

    fn insert_hint_unchecked(
        hints: &Cache<Bytes, CommitHint>,
        compact_key: &Bytes,
        hint: CommitHint,
    ) {
        if let EntryResult::Vacant(guard) = hints.entry(compact_key, None, |_k, cur| {
            if hint.commit >= cur.commit {
                *cur = hint;
            }
            EntryAction::Retain(())
        }) {
            let _ = guard.insert(hint);
        }
    }

    pub(super) fn record_commit_hint(&self, key: &[u8], hint: CommitHint) {
        if let Some(values) = &self.value_cache {
            values.remove_if(key, |cur| cur.commit < hint.commit);
        }
        let Some(hints) = &self.commit_hints else {
            return;
        };
        if !Self::should_upsert_hint(hints, key, hint) {
            return;
        }
        let owned = Bytes::copy_from_slice(key);
        Self::insert_hint_unchecked(hints, &owned, hint);
    }

    pub(super) fn record_put_compact(
        &self,
        compact_key: Bytes,
        commit: CommitVersion,
        meta: CachedMeta,
        compact_value: Bytes,
        chunks: u16,
    ) {
        let raw_len = u32::try_from(compact_value.len()).unwrap_or(u32::MAX);
        let hint = CommitHint {
            commit,
            raw_len,
            chunks,
        };
        if let Some(hints) = &self.commit_hints
            && Self::should_upsert_hint(hints, &compact_key, hint)
        {
            Self::insert_hint_unchecked(hints, &compact_key, hint);
        }
        let Some(values) = &self.value_cache else {
            return;
        };
        if compact_value.is_empty() || compact_value.len() > VALUE_CACHE_MAX_BYTES {
            values.remove_if(compact_key.as_ref(), |cur| cur.commit <= commit);
            return;
        }
        if values
            .peek(compact_key.as_ref())
            .is_some_and(|cur| cur.commit > commit)
        {
            return;
        }
        Self::insert_value_unchecked(values, compact_key, commit, meta, compact_value);
    }

    pub(super) fn evict_before(&self, key: &[u8], commit: CommitVersion) {
        if let Some(hints) = &self.commit_hints
            && hints.peek(key).is_some_and(|cur| cur.commit < commit)
        {
            hints.remove_if(key, |cur| cur.commit < commit);
        }
        if let Some(values) = &self.value_cache
            && values.peek(key).is_some_and(|cur| cur.commit < commit)
        {
            values.remove_if(key, |cur| cur.commit < commit);
        }
    }

    pub(super) fn observe_live(&self, key: &[u8], meta: &KeyValueMeta, policy: CacheWritePolicy) {
        if meta.raw_len == 0 {
            self.evict_up_to(key, meta.commit);
        } else if policy == CacheWritePolicy::EvictOnly {
            self.evict_before(key, meta.commit);
        } else {
            self.record_commit_hint(key, CommitHint::from_meta(meta));
        }
    }

    pub(super) fn record_live_read(
        &self,
        key: &[u8],
        meta: &KeyValueMeta,
        value: &Bytes,
        policy: CacheWritePolicy,
    ) {
        self.observe_live(key, meta, policy);
        if policy != CacheWritePolicy::FillValue
            || value.is_empty()
            || value.len() > VALUE_CACHE_MAX_BYTES
        {
            return;
        }
        let Some(values) = &self.value_cache else {
            return;
        };
        if values
            .peek(key)
            .is_some_and(|cur| cur.commit >= meta.commit)
        {
            return;
        }
        let compact_value = if meta.chunks <= 1 {
            Bytes::copy_from_slice(value)
        } else {
            value.clone()
        };
        Self::insert_value_unchecked(
            values,
            Bytes::copy_from_slice(key),
            meta.commit,
            CachedMeta::from_kv_meta(meta),
            compact_value,
        );
    }

    fn insert_value_unchecked(
        values: &Cache<Bytes, CachedValue, ValueWeighter>,
        compact_key: Bytes,
        commit: CommitVersion,
        meta: CachedMeta,
        compact_value: Bytes,
    ) {
        let new_len = compact_value.len();
        let mut entry = Some(CachedValue {
            commit,
            meta,
            value: compact_value,
        });
        match values.entry(&compact_key, None, |_k, cur| {
            if commit < cur.commit {
                EntryAction::Retain(())
            } else if new_len <= cur.value.len() {
                *cur = entry.take().expect("cached value entry");
                EntryAction::Retain(())
            } else {
                EntryAction::ReplaceWithGuard
            }
        }) {
            EntryResult::Vacant(guard) | EntryResult::Replaced(guard, _) => {
                let _ = guard.insert(entry.take().expect("cached value entry"));
            }
            EntryResult::Retained(()) | EntryResult::Removed(_, _) | EntryResult::Timeout => {}
        }
    }

    fn evict_stale_value(&self, key: &[u8], max_commit: CommitVersion) {
        if let Some(values) = &self.value_cache {
            values.remove_if(key, |cur| cur.commit <= max_commit);
        }
    }

    pub(super) fn record_delete(&self, key: &[u8], commit: CommitVersion) {
        self.evict_up_to(key, commit);
    }

    pub(super) fn evict_up_to(&self, key: &[u8], max_commit: CommitVersion) {
        if let Some(hints) = &self.commit_hints {
            hints.remove_if(key, |cur| cur.commit <= max_commit);
        }
        self.evict_stale_value(key, max_commit);
    }
}
