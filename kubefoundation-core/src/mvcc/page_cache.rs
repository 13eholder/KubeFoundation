// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use bytes::Bytes;
use quick_cache::sync::Cache;
use tokio::time::Instant;

const PAGE_COUNT_CACHE_CAPACITY: usize = 1024;
const PAGE_COUNT_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct PageCountKey {
    pub(super) start: Bytes,
    pub(super) end: Option<Bytes>,
    pub(super) revision: i64,
}

#[derive(Clone, Copy)]
struct PageCountEntry {
    remaining: i64,
    inserted_at: Instant,
}

pub(super) struct PageCountCache {
    entries: Cache<PageCountKey, PageCountEntry>,
}

impl PageCountCache {
    pub(super) fn new() -> Self {
        Self {
            entries: Cache::new(PAGE_COUNT_CACHE_CAPACITY),
        }
    }

    pub(super) fn get(&self, key: &PageCountKey) -> Option<i64> {
        let entry = self.entries.get(key)?;
        if Instant::now().saturating_duration_since(entry.inserted_at) >= PAGE_COUNT_CACHE_TTL {
            self.entries
                .remove_if(key, |cur| cur.inserted_at == entry.inserted_at);
            return None;
        }
        Some(entry.remaining)
    }

    pub(super) fn insert(&self, key: PageCountKey, remaining: i64) {
        if remaining <= 0 {
            return;
        }
        self.entries.insert(
            key,
            PageCountEntry {
                remaining,
                inserted_at: Instant::now(),
            },
        );
    }
}
