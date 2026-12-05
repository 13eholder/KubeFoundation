use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

const PAGE_COUNT_CACHE_CAPACITY: usize = 1024;
const PAGE_COUNT_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct PageCountKey {
    pub(super) start: Bytes,
    pub(super) end: Option<Bytes>,
    pub(super) revision: i64,
}

struct PageCountEntry {
    remaining: i64,
    inserted_at: Instant,
    last_used: u64,
}

pub(super) struct PageCountCache {
    entries: HashMap<PageCountKey, PageCountEntry>,
    clock: u64,
}

impl PageCountCache {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::new(),
            clock: 0,
        }
    }

    pub(super) fn get(&mut self, key: &PageCountKey) -> Option<i64> {
        let now = Instant::now();
        let expired = self.entries.get(key).is_some_and(|entry| {
            now.saturating_duration_since(entry.inserted_at) >= PAGE_COUNT_CACHE_TTL
        });
        if expired {
            self.entries.remove(key);
            return None;
        }
        let entry = self.entries.get_mut(key)?;
        self.clock += 1;
        entry.last_used = self.clock;
        Some(entry.remaining)
    }

    pub(super) fn insert(&mut self, key: PageCountKey, remaining: i64) {
        if remaining <= 0 {
            return;
        }
        let now = Instant::now();
        if !self.entries.contains_key(&key) && self.entries.len() >= PAGE_COUNT_CACHE_CAPACITY {
            self.entries.retain(|_, entry| {
                now.saturating_duration_since(entry.inserted_at) < PAGE_COUNT_CACHE_TTL
            });
            if self.entries.len() >= PAGE_COUNT_CACHE_CAPACITY
                && let Some(evict) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(k, _)| k.clone())
            {
                self.entries.remove(&evict);
            }
        }
        self.clock += 1;
        self.entries.insert(
            key,
            PageCountEntry {
                remaining,
                inserted_at: now,
                last_used: self.clock,
            },
        );
    }
}
