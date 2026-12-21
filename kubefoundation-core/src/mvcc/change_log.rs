// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

use crate::Error;
use crate::layout::ChangeRecord;
use crate::metrics::record_watch_change_log_lookup;
use crate::rev::CommitVersion;

const CHANGE_LOG_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_LOG_SEGMENTS: usize = 4096;
const SEG_OVERHEAD_BYTES: usize = 128;
const RAW_ROW_OVERHEAD_BYTES: usize = 56;

pub(super) type RawChangeRow = (CommitVersion, u16, ChangeRecord);

#[derive(Clone)]
pub(super) struct LogSegment {
    pub(super) end_rev: i64,
    pub(super) rows: Arc<[RawChangeRow]>,
    bytes: usize,
}

struct InflightLoad {
    end_rev: i64,
    progress: watch::Receiver<i64>,
}

#[derive(Default)]
struct ChangeLogInner {
    segments: BTreeMap<i64, LogSegment>,
    inflight: BTreeMap<i64, InflightLoad>,
    total_bytes: usize,
    compact: i64,
}

/// Bounded (64 MiB / 4096 segments) ordered cache of raw `SUB_CHANGE` segments with range-based
/// singleflight coalescing for concurrent lagging Watch streams.
pub(super) struct ChangeLogCache {
    inner: Arc<Mutex<ChangeLogInner>>,
}

pub(super) enum LogAccess {
    Cached(LogSegment),
    Load(FlightGuard),
    Wait(Waiter),
}

pub(super) struct Waiter {
    start: i64,
    progress: watch::Receiver<i64>,
}

impl Waiter {
    pub(super) async fn wait(mut self, deadline: Instant) -> Result<(), Error> {
        let _ = timeout_at(deadline, self.progress.wait_for(|&rev| rev >= self.start))
            .await
            .map_err(|_| Error::Timeout)?;
        Ok(())
    }
}

pub(super) struct FlightGuard {
    inner: Arc<Mutex<ChangeLogInner>>,
    start: i64,
    end: i64,
    progress: watch::Sender<i64>,
}

impl FlightGuard {
    pub(super) fn end(&self) -> i64 {
        self.end
    }

    pub(super) fn publish(mut self, frontier: i64, rows: Arc<[RawChangeRow]>) -> Option<Self> {
        assert!((self.start..=self.end).contains(&frontier));
        let bytes = rows.iter().fold(SEG_OVERHEAD_BYTES, |n, (_, _, change)| {
            n.saturating_add(RAW_ROW_OVERHEAD_BYTES)
                .saturating_add(change.key.len())
        });
        let mut inner = self.inner.lock().expect("change log cache poisoned");
        let load = inner
            .inflight
            .remove(&self.start)
            .expect("active log reservation");
        if frontier >= inner.compact && bytes <= CHANGE_LOG_CACHE_BYTES {
            inner.segments.insert(
                self.start,
                LogSegment {
                    end_rev: frontier,
                    rows,
                    bytes,
                },
            );
            inner.total_bytes += bytes;
            while inner.segments.len() > MAX_LOG_SEGMENTS
                || inner.total_bytes > CHANGE_LOG_CACHE_BYTES
            {
                inner.evict_first();
            }
        }
        self.start = frontier + 1;
        if self.start <= self.end {
            inner.inflight.insert(self.start, load);
        }
        drop(inner);
        self.progress.send_replace(frontier);
        (self.start <= self.end).then_some(self)
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        // Clear any unfinished reservation on error or cancellation so waiters can retry.
        if self.start <= self.end {
            self.inner
                .lock()
                .expect("change log cache poisoned")
                .inflight
                .remove(&self.start);
        }
    }
}

impl ChangeLogInner {
    fn evict_first(&mut self) {
        let (_, old) = self.segments.pop_first().expect("nonempty segments");
        self.total_bytes -= old.bytes;
    }
}

impl ChangeLogCache {
    pub(super) fn new(compact: i64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ChangeLogInner {
                compact,
                ..Default::default()
            })),
        }
    }

    pub(super) fn evict_compacted(&self, compact: i64) {
        let mut inner = self.inner.lock().expect("change log cache poisoned");
        inner.compact = inner.compact.max(compact);
        while inner
            .segments
            .first_key_value()
            .is_some_and(|(_, seg)| seg.end_rev < compact)
        {
            inner.evict_first();
        }
    }

    pub(super) fn total_bytes(&self) -> usize {
        self.inner
            .lock()
            .expect("change log cache poisoned")
            .total_bytes
    }

    pub(super) fn acquire(&self, start: i64, target: i64) -> LogAccess {
        debug_assert!(start <= target);
        let mut inner = self.inner.lock().expect("change log cache poisoned");
        if let Some((_, seg)) = inner.segments.range(..=start).next_back()
            && start <= seg.end_rev
        {
            return LogAccess::Cached(seg.clone());
        }
        if let Some((_, load)) = inner.inflight.range(..=start).next_back()
            && start <= load.end_rev
        {
            let progress = load.progress.clone();
            drop(inner);
            record_watch_change_log_lookup("wait");
            return LogAccess::Wait(Waiter { start, progress });
        }
        let mut end = target;
        if let Some((&next, _)) = inner.segments.range(start..).next() {
            end = end.min(next - 1);
        }
        if let Some((&next, _)) = inner.inflight.range(start..).next() {
            end = end.min(next - 1);
        }
        let (progress, rx) = watch::channel(start - 1);
        inner.inflight.insert(
            start,
            InflightLoad {
                end_rev: end,
                progress: rx,
            },
        );
        LogAccess::Load(FlightGuard {
            inner: Arc::clone(&self.inner),
            start,
            end,
            progress,
        })
    }
}
