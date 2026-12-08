use std::time::Duration;

use metrics::{
    Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};

pub(crate) struct TxCounters {
    pub(crate) bytes_read: u64,
    pub(crate) bytes_written: u64,
    pub(crate) keys_values_fetched: u64,
    pub(crate) call_get: u64,
    pub(crate) call_set: u64,
    pub(crate) call_clear: u64,
    pub(crate) call_clear_range: u64,
    pub(crate) call_atomic_op: u64,
}

const TX_DURATION_SECONDS: &str = "kubefoundation_tx_duration_seconds";
const TX_PHASE_DURATION_SECONDS: &str = "kubefoundation_tx_phase_duration_seconds";
const FDB_GRV_DURATION_SECONDS: &str = "kubefoundation_fdb_grv_duration_seconds";
const TX_ATTEMPTS: &str = "kubefoundation_tx_attempts";
const TX_RETRIES_TOTAL: &str = "kubefoundation_tx_retries_total";
const TX_READ_BYTES: &str = "kubefoundation_tx_read_bytes";
const TX_WRITTEN_BYTES: &str = "kubefoundation_tx_written_bytes";
const TX_KEYS_FETCHED_TOTAL: &str = "kubefoundation_tx_keys_fetched_total";
const TX_APPROX_SIZE_BYTES: &str = "kubefoundation_tx_approx_size_bytes";
const TX_FDB_OPS_TOTAL: &str = "kubefoundation_tx_fdb_ops_total";
const FDB_CLIENT_MAIN_THREAD_BUSYNESS: &str = "kubefoundation_fdb_client_main_thread_busyness";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxOp {
    Range,
    RangeCounter,
    TxnCas,
    LeaseGrant,
    Compact,
    CompactRevision,
    CompactReclaim,
    WatchHead,
    WatchBarrier,
    WatchSync,
    WatchRecover,
    LeaseFindExpired,
    LeaseRevoke,
    StorageStatus,
    ClusterMeta,
    ElectionObserve,
    ElectionCampaign,
    ElectionRenew,
    ElectionStepDown,
}

impl TxOp {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            TxOp::Range => "range",
            TxOp::RangeCounter => "range_counter",
            TxOp::TxnCas => "txn_cas",
            TxOp::LeaseGrant => "lease_grant",
            TxOp::Compact => "compact",
            TxOp::CompactRevision => "compact_revision",
            TxOp::CompactReclaim => "compact_reclaim",
            TxOp::WatchHead => "watch_head",
            TxOp::WatchBarrier => "watch_barrier",
            TxOp::WatchSync => "watch_sync",
            TxOp::WatchRecover => "watch_recover",
            TxOp::LeaseFindExpired => "lease_find_expired",
            TxOp::LeaseRevoke => "lease_revoke",
            TxOp::StorageStatus => "storage_status",
            TxOp::ClusterMeta => "cluster_meta",
            TxOp::ElectionObserve => "election_observe",
            TxOp::ElectionCampaign => "election_campaign",
            TxOp::ElectionRenew => "election_renew",
            TxOp::ElectionStepDown => "election_step_down",
        }
    }

    pub(crate) fn tracks_approx_size(self) -> bool {
        matches!(
            self,
            TxOp::TxnCas
                | TxOp::LeaseGrant
                | TxOp::Compact
                | TxOp::CompactReclaim
                | TxOp::LeaseRevoke
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxOutcome {
    Ok,
    Aborted,
    Timeout,
    Cancelled,
    LeadershipLost,
    Error,
}

impl TxOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            TxOutcome::Ok => "ok",
            TxOutcome::Aborted => "aborted",
            TxOutcome::Timeout => "timeout",
            TxOutcome::Cancelled => "cancelled",
            TxOutcome::LeadershipLost => "leadership_lost",
            TxOutcome::Error => "error",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetryReason {
    NotCommitted,
    MaybeCommitted,
    Retryable,
}

impl RetryReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RetryReason::NotCommitted => "retryable_not_committed",
            RetryReason::MaybeCommitted => "maybe_committed",
            RetryReason::Retryable => "retryable",
        }
    }
}

pub(super) fn register_descriptions() {
    describe_histogram!(
        TX_DURATION_SECONDS,
        Unit::Seconds,
        "End-to-end duration of a logical FDB transaction operation including retries"
    );
    describe_histogram!(
        TX_PHASE_DURATION_SECONDS,
        Unit::Seconds,
        "Duration of FDB transaction phases by op and phase"
    );
    describe_histogram!(
        FDB_GRV_DURATION_SECONDS,
        Unit::Seconds,
        "Duration of FDB get_read_version calls"
    );
    describe_counter!(
        TX_KEYS_FETCHED_TOTAL,
        Unit::Count,
        "Total key-value pairs fetched across all attempts of a logical transaction operation"
    );
    describe_histogram!(
        TX_ATTEMPTS,
        Unit::Count,
        "Number of FDB attempts taken by a logical transaction operation"
    );
    describe_counter!(
        TX_RETRIES_TOTAL,
        Unit::Count,
        "Total number of FDB transaction retries"
    );
    describe_histogram!(
        TX_READ_BYTES,
        Unit::Bytes,
        "Total bytes read across all attempts of a logical transaction operation"
    );
    describe_histogram!(
        TX_WRITTEN_BYTES,
        Unit::Bytes,
        "Total bytes written across all attempts of a logical transaction operation"
    );
    describe_histogram!(
        TX_APPROX_SIZE_BYTES,
        Unit::Bytes,
        "Approximate FDB transaction mutation and conflict range size before commit"
    );
    describe_counter!(
        TX_FDB_OPS_TOTAL,
        Unit::Count,
        "Total FDB primitive operations executed"
    );
    describe_gauge!(
        FDB_CLIENT_MAIN_THREAD_BUSYNESS,
        Unit::Count,
        "FoundationDB client network thread busyness"
    );
}

pub(crate) fn record_tx_retry(op: TxOp, reason: RetryReason) {
    counter!(TX_RETRIES_TOTAL, "op" => op.as_str(), "reason" => reason.as_str()).increment(1);
}

pub(crate) fn record_tx_finish(
    op: TxOp,
    outcome: TxOutcome,
    duration: Duration,
    attempts: u32,
    totals: &TxCounters,
    approx_size_bytes: Option<i64>,
) {
    let op_str = op.as_str();
    histogram!(TX_DURATION_SECONDS, "op" => op_str, "outcome" => outcome.as_str())
        .record(duration.as_secs_f64());
    histogram!(TX_ATTEMPTS, "op" => op_str).record(f64::from(attempts));
    histogram!(TX_READ_BYTES, "op" => op_str).record(totals.bytes_read as f64);
    histogram!(TX_WRITTEN_BYTES, "op" => op_str).record(totals.bytes_written as f64);
    if let Some(size) = approx_size_bytes.filter(|&s| s >= 0) {
        histogram!(TX_APPROX_SIZE_BYTES, "op" => op_str).record(size as f64);
    }
    if totals.keys_values_fetched > 0 {
        counter!(TX_KEYS_FETCHED_TOTAL, "op" => op_str).increment(totals.keys_values_fetched);
    }
    record_cmd(op_str, "get", totals.call_get);
    record_cmd(op_str, "set", totals.call_set);
    record_cmd(op_str, "clear", totals.call_clear);
    record_cmd(op_str, "clear_range", totals.call_clear_range);
    record_cmd(op_str, "atomic", totals.call_atomic_op);
}

pub(crate) fn record_tx_phase(op: TxOp, phase: &'static str, duration: Duration) {
    histogram!(TX_PHASE_DURATION_SECONDS, "op" => op.as_str(), "phase" => phase)
        .record(duration.as_secs_f64());
}

pub(crate) fn record_fdb_grv(duration: Duration) {
    histogram!(FDB_GRV_DURATION_SECONDS).record(duration.as_secs_f64());
}

fn record_cmd(op: &'static str, cmd: &'static str, count: u64) {
    if count > 0 {
        counter!(TX_FDB_OPS_TOTAL, "op" => op, "cmd" => cmd).increment(count);
    }
}

pub(crate) fn record_main_thread_busyness(busyness: f64) {
    gauge!(FDB_CLIENT_MAIN_THREAD_BUSYNESS).set(busyness);
}
