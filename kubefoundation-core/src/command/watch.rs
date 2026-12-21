// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::{KeySpan, KeyValue};

pub(crate) const KV_OVERHEAD_BYTES: usize = 64;
pub(crate) const EVENT_OVERHEAD_BYTES: usize = 32;
pub(crate) const BATCH_OVERHEAD_BYTES: usize = 64;
pub(crate) const ENTRY_OVERHEAD_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventType {
    Put,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Event {
    pub(crate) kind: EventType,
    pub(crate) kv: KeyValue,
    pub(crate) prev_kv: Option<KeyValue>,
}

impl Event {
    pub(crate) fn payload_bytes(&self) -> usize {
        let mut bytes = self.kv.key.len() + self.kv.value.len();
        if let Some(prev) = &self.prev_kv {
            bytes += prev.value.len();
            // Avoid double-counting when `prev_kv` shares the compacted `Bytes` key buffer.
            if prev.key.as_ptr() != self.kv.key.as_ptr() {
                bytes += prev.key.len();
            }
        }
        bytes
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WatchFilter {
    pub(crate) keys: KeySpan,
    pub(crate) prev_kv: bool,
}

impl WatchFilter {
    pub(crate) fn select(&self, events: &[Event], start: i64, end: i64) -> Vec<Event> {
        events
            .iter()
            .filter(|event| {
                (start..=end).contains(&event.kv.mod_revision) && self.keys.matches(&event.kv.key)
            })
            .map(|event| Event {
                kind: event.kind,
                kv: event.kv.clone(),
                prev_kv: if self.prev_kv {
                    event.prev_kv.clone()
                } else {
                    None
                },
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WatchCreate {
    pub(crate) filter: WatchFilter,
    pub(crate) start_revision: i64,
    pub(crate) progress_notify: bool,
}

pub(crate) fn event_bytes(event: &Event) -> usize {
    estimated_event_bytes(
        event.kv.key.len(),
        event.kv.value.len(),
        event.prev_kv.as_ref().map(|kv| kv.value.len()),
    )
}

pub(crate) fn estimated_event_bytes(
    key_len: usize,
    value_len: usize,
    prev_value_len: Option<usize>,
) -> usize {
    let kv = key_len
        .saturating_add(value_len)
        .saturating_add(KV_OVERHEAD_BYTES);
    let prev = prev_value_len.map_or(0, |len| {
        key_len
            .saturating_add(len)
            .saturating_add(KV_OVERHEAD_BYTES)
    });
    kv.saturating_add(prev).saturating_add(EVENT_OVERHEAD_BYTES)
}

/// Complete-revision event page pushed through `PageRing` and storage replay.
///
/// When `compacted` is `true`, `events` is empty and the page marks a compaction watermark boundary.
#[derive(Debug)]
pub(crate) struct ChangePage {
    pub(crate) events: Vec<Event>,
    pub(crate) revision: i64,
    pub(crate) compact_revision: i64,
    pub(crate) compacted: bool,
}
