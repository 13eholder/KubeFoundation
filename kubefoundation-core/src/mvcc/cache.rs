use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use bytes::Bytes;

use crate::command::KeyValue;
use crate::rev::CommitVersion;

const SHARDS: usize = 16;
const ENTRY_OVERHEAD: usize = 128;

struct CacheEntry {
    commit: CommitVersion,
    kv: KeyValue,
    bytes: usize,
    seq: u64,
}

struct Shard {
    entries: HashMap<Bytes, CacheEntry>,
    fifo: VecDeque<(Bytes, u64)>,
    used_bytes: usize,
    next_seq: u64,
}

impl Shard {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            fifo: VecDeque::new(),
            used_bytes: 0,
            next_seq: 1,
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

pub(crate) struct ValueCache {
    shards: [Mutex<Shard>; SHARDS],
    shard_cap: usize,
}

impl ValueCache {
    pub(crate) fn new(capacity_bytes: usize) -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(Shard::new())),
            shard_cap: capacity_bytes / SHARDS,
        }
    }

    pub(crate) fn get(&self, key: &[u8], commit: CommitVersion) -> Option<KeyValue> {
        if self.shard_cap == 0 {
            return None;
        }
        let shard = self.shards[shard_index(key)]
            .lock()
            .expect("value cache shard lock poisoned");
        shard
            .entries
            .get(key)
            .filter(|entry| entry.commit == commit)
            .map(|entry| entry.kv.clone())
    }

    pub(crate) fn insert(&self, key: Bytes, commit: CommitVersion, kv: KeyValue) {
        if self.shard_cap == 0 {
            return;
        }
        let bytes = key
            .len()
            .saturating_add(kv.value.len())
            .saturating_add(ENTRY_OVERHEAD);
        let mut shard = self.shards[shard_index(&key)]
            .lock()
            .expect("value cache shard lock poisoned");
        if let Some(old) = shard.entries.remove(&key) {
            shard.used_bytes -= old.bytes;
        }
        if bytes > self.shard_cap {
            shard.compact_if_bloated();
            return;
        }
        while shard.used_bytes + bytes > self.shard_cap {
            let Some((old_key, old_seq)) = shard.fifo.pop_front() else {
                break;
            };
            if shard
                .entries
                .get(&old_key)
                .is_some_and(|entry| entry.seq == old_seq)
                && let Some(removed) = shard.entries.remove(&old_key)
            {
                shard.used_bytes -= removed.bytes;
            }
        }
        let seq = shard.next_seq;
        shard.next_seq = shard.next_seq.wrapping_add(1);
        shard.used_bytes += bytes;
        shard.fifo.push_back((key.clone(), seq));
        shard.entries.insert(
            key,
            CacheEntry {
                commit,
                kv,
                bytes,
                seq,
            },
        );
        shard.compact_if_bloated();
    }

    pub(crate) fn remove(&self, key: &[u8]) {
        if self.shard_cap == 0 {
            return;
        }
        let mut shard = self.shards[shard_index(key)]
            .lock()
            .expect("value cache shard lock poisoned");
        if let Some(old) = shard.entries.remove(key) {
            shard.used_bytes -= old.bytes;
            shard.compact_if_bloated();
        }
    }
}

fn shard_index(key: &[u8]) -> usize {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    (hash as usize) & (SHARDS - 1)
}

#[cfg(test)]
#[path = "../../tests/unit/cache.rs"]
mod tests;
