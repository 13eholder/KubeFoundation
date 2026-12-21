// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Low-cardinality Prometheus metric definitions and recording helpers.
//!
//! Metric names and units are grouped by subsystem and registered once at process startup
//! via [`register_metric_descriptions`].

mod kv;
mod leader;
mod lease;
mod range;
mod storage;
mod tx;
mod watch;

pub(crate) use kv::{record_grpc_request, record_txn_cas};
pub(crate) use leader::{
    LeaderTransition, RenewOutcome, record_leader_renew, record_leader_state,
    record_leader_transition,
};
pub(crate) use lease::{ReapOutcome, record_lessor_reap};
pub(crate) use range::{
    RangeScanMode, record_commit_hint_prefetch, record_page_count_lookup,
    record_range_historical_read, record_range_scan, record_range_split, record_range_tombstone,
    record_value_cache_bytes, record_value_cache_lookup,
};
pub(crate) use storage::{
    ReclaimOutcome, record_compact_revisions, record_compactor_batch,
    record_compactor_pacer_bypass, record_revision_current, record_storage_status,
};
pub(crate) use tx::{
    RetryReason, TxCounters, TxOutcome, record_cmd, record_fdb_grv, record_main_thread_busyness,
    record_tx_finish, record_tx_phase, record_tx_retry,
};
pub(crate) use watch::{
    WatchSnapshot, record_watch_barrier, record_watch_change_log_lookup,
    record_watch_commit_to_publish, record_watch_events_sent, record_watch_lagged_resync,
    record_watch_recent_lookup, record_watch_session_killed, record_watch_snapshot,
};

/// Registers units and descriptions for all `kubefoundation_*` metrics.
///
/// Call once after installing the global `metrics` recorder.
pub fn register_metric_descriptions() {
    kv::register_descriptions();
    tx::register_descriptions();
    range::register_descriptions();
    storage::register_descriptions();
    watch::register_descriptions();
    leader::register_descriptions();
    lease::register_descriptions();
}
