// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use quick_cache::sync::{Cache, DefaultLifecycle, EntryAction, EntryResult};
use quick_cache::{DefaultHashBuilder, OptionsBuilder, Weighter};

use crate::command::KeyValue;
use crate::layout::KeyValueMeta;
use crate::metrics::record_value_cache_lookup;
use crate::rev::CommitVersion;

pub(super) const SPECULATIVE_MAX_BYTES: usize = 128 * 1024;
pub(super) const VALUE_CACHE_MAX_BYTES: usize = 256 * 1024;
const VALUE_CACHE_ESTIMATED_ENTRY_BYTES: usize = 32 * 1024;
const VALUE_CACHE_MAX_SHARDS: usize = 64;
const VALUE_CACHE_MIN_SHARD_BYTES: usize = VALUE_CACHE_MAX_BYTES * 2;

/// Cache write policy separating hot point/write fills from bulk range scans.
///
/// - `FillValue`: updates both `commit_hints` and `value_cache` (point reads, commits, CAS else-get).
/// - `HintOnly`: reads `value_cache` but only updates `commit_hints` on miss (list/page scans).
/// - `EvictOnly`: never inserts; evicts stale entries observed during count or keys-only scans.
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
}

impl CommitHint {
    pub(super) fn from_meta(meta: &KeyValueMeta) -> Self {
        Self {
            commit: meta.commit,
            raw_len: meta.raw_len,
        }
    }

    fn can_speculate(self) -> bool {
        let len = self.raw_len as usize;
        len > 0 && len <= SPECULATIVE_MAX_BYTES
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

/// Two-tier leader-local cache: lightweight `commit_hints` for speculative prefetch and a
/// byte-weighted `value_cache` for hot values.
///
/// # Invariants
/// Every live value hit is validated against the current transaction's `SUB_LATEST` `(commit, raw_len)`
/// so stale data is never returned; updates advance monotonically by [`CommitVersion`].
pub(super) struct MvccCache {
    commit_hints: Cache<Bytes, CommitHint>,
    value_cache: Cache<Bytes, CachedValue, ValueWeighter>,
}

impl MvccCache {
    pub(super) fn new(commit_entries: usize, value_bytes: usize) -> Self {
        debug_assert!(commit_entries > 0 && value_bytes > 0);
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
        Self {
            commit_hints: Cache::new(commit_entries),
            value_cache: Cache::with_options(
                options,
                ValueWeighter,
                DefaultHashBuilder::default(),
                DefaultLifecycle::default(),
            ),
        }
    }

    pub(super) fn value_cache_bytes(&self) -> u64 {
        self.value_cache.weight()
    }

    pub(super) fn prefetch(&self, key: &[u8]) -> Option<CachePrefetch> {
        let hint = self.commit_hints.get(key);
        if let Some(entry) = self.value_cache.get(key) {
            if let Some(hint) = hint
                && entry.commit < hint.commit
            {
                self.value_cache
                    .remove_if(key, |cur| cur.commit < hint.commit);
            } else {
                return Some(CachePrefetch::Value {
                    commit: entry.commit,
                    value: entry.value,
                });
            }
        }
        hint.map(CachePrefetch::Speculate)
    }

    pub(super) fn lookup_value(
        &self,
        key: &[u8],
        commit: CommitVersion,
        raw_len: u32,
    ) -> Option<Bytes> {
        let Some(entry) = self.value_cache.get(key) else {
            record_value_cache_lookup(false);
            return None;
        };
        self.validate_cached(key, commit, raw_len as usize, entry.commit, entry.value)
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
            self.lookup_value(key, meta.commit, meta.raw_len)?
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
        let Some(entry) = self.value_cache.get(key) else {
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
            self.value_cache.remove_if(key, |cur| cur.commit < commit);
        }
        record_value_cache_lookup(false);
        None
    }

    fn should_upsert_hint(&self, key: &[u8], hint: CommitHint) -> bool {
        if !hint.can_speculate() {
            self.commit_hints
                .remove_if(key, |cur| cur.commit <= hint.commit);
            return false;
        }
        !self
            .commit_hints
            .peek(key)
            .is_some_and(|cur| cur.commit > hint.commit || cur == hint)
    }

    fn insert_hint_unchecked(&self, compact_key: &Bytes, hint: CommitHint) {
        if let EntryResult::Vacant(guard) = self.commit_hints.entry(compact_key, None, |_k, cur| {
            if hint.commit >= cur.commit {
                *cur = hint;
            }
            EntryAction::Retain(())
        }) {
            let _ = guard.insert(hint);
        }
    }

    pub(super) fn record_commit_hint(&self, key: &[u8], hint: CommitHint) {
        self.value_cache
            .remove_if(key, |cur| cur.commit < hint.commit);
        if self.should_upsert_hint(key, hint) {
            self.insert_hint_unchecked(&Bytes::copy_from_slice(key), hint);
        }
    }

    pub(super) fn record_put_compact(
        &self,
        compact_key: Bytes,
        commit: CommitVersion,
        meta: CachedMeta,
        compact_value: Bytes,
    ) {
        let raw_len = u32::try_from(compact_value.len()).unwrap_or(u32::MAX);
        let hint = CommitHint { commit, raw_len };
        if self.should_upsert_hint(&compact_key, hint) {
            self.insert_hint_unchecked(&compact_key, hint);
        }
        if compact_value.is_empty() || compact_value.len() > VALUE_CACHE_MAX_BYTES {
            self.evict_stale_value(&compact_key, commit);
            return;
        }
        if self
            .value_cache
            .peek(compact_key.as_ref())
            .is_some_and(|cur| cur.commit > commit)
        {
            return;
        }
        self.insert_value_unchecked(compact_key, commit, meta, compact_value);
    }

    pub(super) fn evict_before(&self, key: &[u8], commit: CommitVersion) {
        if self
            .commit_hints
            .peek(key)
            .is_some_and(|cur| cur.commit < commit)
        {
            self.commit_hints.remove_if(key, |cur| cur.commit < commit);
        }
        if self
            .value_cache
            .peek(key)
            .is_some_and(|cur| cur.commit < commit)
        {
            self.value_cache.remove_if(key, |cur| cur.commit < commit);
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
        if self
            .value_cache
            .peek(key)
            .is_some_and(|cur| cur.commit >= meta.commit)
        {
            return;
        }
        // Compact single-chunk values so cached `Bytes` do not pin an entire FDB read buffer.
        let compact_value = if meta.chunks <= 1 {
            Bytes::copy_from_slice(value)
        } else {
            value.clone()
        };
        self.insert_value_unchecked(
            Bytes::copy_from_slice(key),
            meta.commit,
            CachedMeta::from_kv_meta(meta),
            compact_value,
        );
    }

    fn insert_value_unchecked(
        &self,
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
        match self.value_cache.entry(&compact_key, None, |_k, cur| {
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
        self.value_cache
            .remove_if(key, |cur| cur.commit <= max_commit);
    }

    pub(super) fn record_delete(&self, key: &[u8], commit: CommitVersion) {
        self.evict_up_to(key, commit);
    }

    pub(super) fn evict_up_to(&self, key: &[u8], max_commit: CommitVersion) {
        self.commit_hints
            .remove_if(key, |cur| cur.commit <= max_commit);
        self.evict_stale_value(key, max_commit);
    }
}
