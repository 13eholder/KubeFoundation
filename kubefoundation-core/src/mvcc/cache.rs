use bytes::Bytes;
use quick_cache::sync::{Cache, EntryAction, EntryResult};

use crate::layout::CHUNK_SIZE;
use crate::metrics::record_value_cache_lookup;
use crate::rev::CommitVersion;

pub(super) const SPECULATIVE_MAX_CHUNKS: u16 = 8;
pub(super) const VALUE_CACHE_MAX_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CommitHint {
    pub(super) commit: CommitVersion,
    pub(super) chunks: u16,
}

impl CommitHint {
    pub(super) fn can_speculate(self) -> bool {
        self.chunks > 0 && self.chunks <= SPECULATIVE_MAX_CHUNKS
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CachedValue {
    commit: CommitVersion,
    value: Bytes,
}

pub(super) struct MvccCache {
    commit_hints: Option<Cache<Bytes, CommitHint>>,
    value_cache: Option<Cache<Bytes, CachedValue>>,
}

impl MvccCache {
    pub(super) fn new(commit_entries: usize, value_entries: usize) -> Self {
        Self {
            commit_hints: (commit_entries > 0).then(|| Cache::new(commit_entries)),
            value_cache: (value_entries > 0).then(|| Cache::new(value_entries)),
        }
    }

    pub(super) fn speculative_hint(&self, key: &[u8]) -> Option<CommitHint> {
        let hint = self.commit_hints.as_ref()?.get(key)?;
        if !hint.can_speculate() {
            return None;
        }
        if let Some(values) = &self.value_cache
            && values
                .peek(key)
                .is_some_and(|cur| cur.commit >= hint.commit)
        {
            return None;
        }
        Some(hint)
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
        if entry.commit == commit && entry.value.len() == len {
            record_value_cache_lookup(true);
            return Some(entry.value);
        }
        if entry.commit < commit || (entry.commit == commit && entry.value.len() != len) {
            values.remove_if(key, |cur| cur.commit <= entry.commit);
        }
        record_value_cache_lookup(false);
        None
    }

    pub(super) fn record_commit_hint(&self, key: &[u8], hint: CommitHint) {
        let Some(hints) = &self.commit_hints else {
            return;
        };
        if hints
            .peek(key)
            .is_some_and(|cur| cur.commit > hint.commit || cur == hint)
        {
            return;
        }
        let owned = Bytes::copy_from_slice(key);
        if let EntryResult::Vacant(guard) = hints.entry(&owned, None, |_k, cur| {
            if hint.commit >= cur.commit {
                *cur = hint;
            }
            EntryAction::Retain(())
        }) {
            let _ = guard.insert(hint);
        }
    }

    pub(super) fn record_put(&self, key: &[u8], commit: CommitVersion, value: &[u8], chunks: u16) {
        self.record_commit_hint(key, CommitHint { commit, chunks });
        let Some(values) = &self.value_cache else {
            return;
        };
        if value.is_empty() || value.len() > VALUE_CACHE_MAX_BYTES {
            values.remove_if(key, |cur| cur.commit <= commit);
            return;
        }
        if values.peek(key).is_some_and(|cur| cur.commit > commit) {
            return;
        }
        let owned_key = Bytes::copy_from_slice(key);
        let mut entry = Some(CachedValue {
            commit,
            value: Bytes::copy_from_slice(value),
        });
        if let EntryResult::Vacant(guard) = values.entry(&owned_key, None, |_k, cur| {
            if commit >= cur.commit {
                *cur = entry.take().expect("cached value entry");
            }
            EntryAction::Retain(())
        }) {
            let _ = guard.insert(entry.take().expect("cached value entry"));
        }
    }

    pub(super) fn record_delete(&self, key: &[u8], commit: CommitVersion) {
        self.evict_up_to(key, commit);
    }

    pub(super) fn evict_up_to(&self, key: &[u8], max_commit: CommitVersion) {
        if let Some(hints) = &self.commit_hints {
            hints.remove_if(key, |cur| cur.commit <= max_commit);
        }
        if let Some(values) = &self.value_cache {
            values.remove_if(key, |cur| cur.commit <= max_commit);
        }
    }
}

#[cfg(test)]
impl MvccCache {
    pub(super) fn commit_hint_for_test(&self, key: &[u8]) -> Option<CommitHint> {
        self.commit_hints.as_ref()?.peek(key)
    }

    pub(super) fn has_value_for_test(&self, key: &[u8]) -> bool {
        self.value_cache
            .as_ref()
            .is_some_and(|values| values.peek(key).is_some())
    }
}
