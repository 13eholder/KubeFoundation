use std::collections::VecDeque;
use std::sync::Arc;

use crate::command::{Event, event_bytes};
use crate::store::WatchPage;

pub(super) struct Entry {
    pub(super) revision: i64,
    pub(super) size: usize,
    pub(super) event: Arc<Event>,
}

/// 固定字节容量的服务端事件缓存
/// frontier(起始entry index)会不断推进
pub(super) struct WatchCache {
    pub(super) entries: VecDeque<Entry>,
    /// 当前最后一个entry对应的seq
    pub(super) seq: u64,
    /// 缓存的有效起始revision
    pub(super) head: i64,
    pub(super) bytes: usize,
    pub(super) budget: usize,
    pub(super) evicted: i64,
    /// syncing watcher的可见性水位,低于skipped的watch entry已被持久压缩跳过
    pub(super) skipped: i64,
}

impl WatchCache {
    pub(super) fn new(head: i64, budget: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            seq: 0,
            head,
            bytes: 0,
            budget,
            evicted: 0,
            skipped: 0,
        }
    }

    pub(super) fn frontier(&self) -> u64 {
        self.seq - self.entries.len() as u64
    }

    pub(super) fn compacted(&self) -> i64 {
        self.skipped.max(self.evicted)
    }

    pub(super) fn publish(&mut self, page: WatchPage) {
        let revision = page.revision;
        if self.head + 1 < page.compact_revision {
            self.skipped = self.skipped.max(page.compact_revision);
            while let Some(front) = self.entries.front() {
                if front.revision >= page.compact_revision {
                    break;
                }
                if let Some(entry) = self.entries.pop_front() {
                    self.bytes -= entry.size;
                }
            }
        }
        for event in page.events {
            let entry_revision = event.kv.mod_revision;
            let size = event_bytes(&event);
            self.bytes += size;
            self.seq += 1;
            self.entries.push_back(Entry {
                revision: entry_revision,
                size,
                event: Arc::new(event),
            });
        }

        if self.bytes > self.budget {
            let low_water = self.budget - self.budget / 8;
            while self.bytes > low_water {
                if let Some(entry) = self.entries.pop_front() {
                    self.bytes -= entry.size;
                    self.evicted = entry.revision;
                }
            }
        }
        self.head = revision;
    }
}
