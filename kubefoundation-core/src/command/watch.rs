use bytes::Bytes;

use super::KeyValue;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyFilter {
    Point(Bytes),
    From(Bytes),
    Range { start: Bytes, end: Bytes },
}

impl KeyFilter {
    pub(crate) fn from_bounds(key: Bytes, range_end: Bytes) -> Self {
        if range_end.is_empty() {
            Self::Point(key)
        } else if range_end.as_ref() == b"\0" {
            let start = if key.as_ref() == b"\0" {
                Bytes::new()
            } else {
                key
            };
            Self::From(start)
        } else {
            Self::Range {
                start: key,
                end: range_end,
            }
        }
    }

    pub(crate) fn point_key(&self) -> Option<&[u8]> {
        match self {
            Self::Point(key) => Some(key),
            Self::From(_) | Self::Range { .. } => None,
        }
    }

    pub(crate) fn matches(&self, key: &[u8]) -> bool {
        match self {
            Self::Point(target) => key == target.as_ref(),
            Self::From(start) => key >= start.as_ref(),
            Self::Range { start, end } => key >= start.as_ref() && key < end.as_ref(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WatchFilter {
    pub(crate) keys: KeyFilter,
    pub(crate) prev_kv: bool,
}

impl WatchFilter {
    pub(crate) fn matches(&self, event: &Event, min_revision: i64) -> bool {
        event.kv.mod_revision >= min_revision && self.keys.matches(&event.kv.key)
    }

    pub(crate) fn project(&self, event: &Event) -> Event {
        let mut out = event.clone();
        if !self.prev_kv {
            out.prev_kv = None;
        }
        out
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WatchCreate {
    pub(crate) filter: WatchFilter,
    pub(crate) start_revision: i64,
    pub(crate) progress_notify: bool,
}

pub(crate) fn event_bytes(event: &Event) -> usize {
    let size = |kv: &KeyValue| kv.key.len() + kv.value.len() + 64;
    size(&event.kv) + event.prev_kv.as_ref().map_or(0, size) + 32
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ChangePageLimit {
    pub(crate) page_bytes: usize,
    pub(crate) bucket_page: usize,
}

#[derive(Debug)]
pub(crate) struct ChangePage {
    pub(crate) events: Vec<Event>,
    pub(crate) revision: i64,
    pub(crate) compact_revision: i64,
    pub(crate) has_prev_kv: bool,
}
