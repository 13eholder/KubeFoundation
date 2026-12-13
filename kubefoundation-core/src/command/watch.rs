use super::{KeySpan, KeyValue};

pub(crate) const KV_OVERHEAD_BYTES: usize = 64;
pub(crate) const EVENT_OVERHEAD_BYTES: usize = 32;
pub(crate) const BATCH_OVERHEAD_BYTES: usize = 64;
pub(crate) const ENTRY_OVERHEAD_BYTES: usize = 128;
pub(crate) const REVOKE_EVENT_OVERHEAD_BYTES: usize = KV_OVERHEAD_BYTES * 2 + EVENT_OVERHEAD_BYTES;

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

#[derive(Debug, Clone)]
pub(crate) struct WatchFilter {
    pub(crate) keys: KeySpan,
    pub(crate) prev_kv: bool,
}

impl WatchFilter {
    pub(crate) fn matches(&self, event: &Event, min_revision: i64) -> bool {
        event.kv.mod_revision >= min_revision && self.keys.matches(&event.kv.key)
    }

    pub(crate) fn project(&self, event: &Event) -> Event {
        self.project_owned(event.clone())
    }

    pub(crate) fn project_owned(&self, mut event: Event) -> Event {
        if !self.prev_kv {
            event.prev_kv = None;
        }
        event
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WatchCreate {
    pub(crate) filter: WatchFilter,
    pub(crate) start_revision: i64,
    pub(crate) progress_notify: bool,
}

pub(crate) fn event_bytes(event: &Event) -> usize {
    let size = |kv: &KeyValue| kv.key.len() + kv.value.len() + KV_OVERHEAD_BYTES;
    size(&event.kv) + event.prev_kv.as_ref().map_or(0, size) + EVENT_OVERHEAD_BYTES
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

#[derive(Debug)]
pub(crate) struct ChangePage {
    pub(crate) events: Vec<Event>,
    pub(crate) revision: i64,
    pub(crate) compact_revision: i64,
    pub(crate) compacted: bool,
}
