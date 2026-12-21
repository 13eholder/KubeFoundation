// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Protocol-independent domain models shared across `service`, `mvcc`, `commit`, and `watcher`.
//!
//! Types here carry no Protobuf, tonic, or FoundationDB dependencies.

mod kv;
mod watch;

pub(crate) use kv::{
    CasTxn, Compare, KeySpan, KeyValue, Mutation, RangeQuery, RangeResult, TxnOutcome,
};
pub(crate) use watch::{
    BATCH_OVERHEAD_BYTES, ChangePage, ENTRY_OVERHEAD_BYTES, Event, EventType, KV_OVERHEAD_BYTES,
    WatchCreate, WatchFilter, estimated_event_bytes, event_bytes,
};
