// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;

use crate::util::continue_key;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeySpan {
    Point(Bytes),
    Range { start: Bytes, end: Bytes },
    From(Bytes),
}

impl KeySpan {
    /// Normalizes etcd `(key, range_end)` bounds into a [`KeySpan`].
    ///
    /// `range_end == b"\0"` denotes an unbounded upper end; `key == b"\0"` with `range_end == b"\0"`
    /// normalizes to all keys (`From("")`).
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

    pub(crate) fn start(&self) -> &[u8] {
        match self {
            Self::Point(key) | Self::From(key) | Self::Range { start: key, .. } => key,
        }
    }

    pub(crate) fn end(&self) -> Option<Bytes> {
        match self {
            Self::Point(key) => Some(continue_key(key).into()),
            Self::Range { end, .. } => Some(end.clone()),
            Self::From(_) => None,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyValue {
    pub(crate) key: Bytes,
    pub(crate) create_revision: i64,
    pub(crate) mod_revision: i64,
    pub(crate) version: i64,
    pub(crate) value: Bytes,
    pub(crate) lease: i64,
}

#[derive(Debug, Clone)]
pub(crate) enum RangeQuery {
    Point {
        key: Bytes,
        revision: i64,
    },
    List {
        span: KeySpan,
        revision: i64,
        keys_only: bool,
    },
    Page {
        span: KeySpan,
        revision: i64,
        limit: i64,
        keys_only: bool,
    },
    Count {
        span: KeySpan,
        revision: i64,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct RangeResult {
    pub(crate) kvs: Vec<KeyValue>,
    pub(crate) more: bool,
    pub(crate) count: i64,
    pub(crate) revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Compare {
    Always,
    Mod(i64),
    Version(i64),
}

#[derive(Debug, Clone)]
pub(crate) enum Mutation {
    Put { value: Bytes, lease: i64 },
    Delete,
}

#[derive(Debug, Clone)]
pub(crate) struct CasTxn {
    pub(crate) key: Bytes,
    pub(crate) compare: Compare,
    pub(crate) then: Mutation,
    pub(crate) get_on_failure: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct TxnOutcome {
    pub(crate) succeeded: bool,
    pub(crate) revision: i64,
    pub(crate) deleted: i64,
    pub(crate) kv: Option<KeyValue>,
}
