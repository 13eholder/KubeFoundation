use std::collections::{HashMap, VecDeque};

use bytes::Bytes;

use crate::command::{ENTRY_OVERHEAD_BYTES, KeyValue};

struct CacheEntry {
    mod_revision: i64,
    kv: KeyValue,
    bytes: usize,
    seq: u64,
}

pub(super) struct ValueCache {
    entries: HashMap<Bytes, CacheEntry>,
    fifo: VecDeque<(Bytes, u64)>,
    used_bytes: usize,
    capacity_bytes: usize,
    next_seq: u64,
}

impl ValueCache {
    pub(super) fn new(capacity_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            fifo: VecDeque::new(),
            used_bytes: 0,
            capacity_bytes,
            next_seq: 1,
        }
    }

    pub(super) fn get(&self, key: &[u8], mod_revision: i64) -> Option<KeyValue> {
        if self.capacity_bytes == 0 {
            return None;
        }
        self.entries
            .get(key)
            .filter(|entry| entry.mod_revision == mod_revision)
            .map(|entry| entry.kv.clone())
    }

    pub(super) fn insert(&mut self, key: Bytes, mod_revision: i64, kv: KeyValue) {
        if self.capacity_bytes == 0 {
            return;
        }
        let bytes = key
            .len()
            .saturating_add(kv.value.len())
            .saturating_add(ENTRY_OVERHEAD_BYTES);
        if let Some(old) = self.entries.remove(&key) {
            self.used_bytes -= old.bytes;
        }
        if bytes > self.capacity_bytes {
            self.compact_if_bloated();
            return;
        }
        while self.used_bytes + bytes > self.capacity_bytes {
            let Some((old_key, old_seq)) = self.fifo.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&old_key)
                .is_some_and(|entry| entry.seq == old_seq)
                && let Some(removed) = self.entries.remove(&old_key)
            {
                self.used_bytes -= removed.bytes;
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.used_bytes += bytes;
        self.fifo.push_back((key.clone(), seq));
        self.entries.insert(
            key,
            CacheEntry {
                mod_revision,
                kv,
                bytes,
                seq,
            },
        );
        self.compact_if_bloated();
    }

    pub(super) fn remove(&mut self, key: &[u8]) {
        if self.capacity_bytes == 0 {
            return;
        }
        if let Some(old) = self.entries.remove(key) {
            self.used_bytes -= old.bytes;
            self.compact_if_bloated();
        }
    }

    fn compact_if_bloated(&mut self) {
        let limit = self.entries.len().saturating_mul(2).max(64);
        if self.fifo.len() <= limit {
            return;
        }
        let entries = &self.entries;
        self.fifo
            .retain(|(key, seq)| entries.get(key).is_some_and(|entry| entry.seq == *seq));
    }
}

#[cfg(test)]
#[path = "../../tests/unit/cache.rs"]
mod tests;
