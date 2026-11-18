use std::time::Duration;

use foundationdb::metrics::CounterMetrics;
use metrics::{
    Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};

const TX_DURATION_SECONDS: &str = "kubefoundation_tx_duration_seconds";
const TX_ATTEMPTS: &str = "kubefoundation_tx_attempts";
const TX_RETRIES_TOTAL: &str = "kubefoundation_tx_retries_total";
const TX_BYTES_READ: &str = "kubefoundation_tx_bytes_read";
const TX_BYTES_WRITTEN: &str = "kubefoundation_tx_bytes_written";
const TX_APPROX_SIZE_BYTES: &str = "kubefoundation_tx_approx_size_bytes";
const TX_FDB_OPS_TOTAL: &str = "kubefoundation_tx_fdb_ops_total";
const FDB_CLIENT_MAIN_THREAD_BUSYNESS: &str = "kubefoundation_fdb_client_main_thread_busyness";
const COMMIT_UNKNOWN_TOTAL: &str = "kubefoundation_commit_unknown_total";
const COMMIT_RECOVERY_TOTAL: &str = "kubefoundation_commit_recovery_total";
const REQ_RECEIPT_INFLIGHT: &str = "kubefoundation_req_receipt_inflight";
const STORAGE_ESTIMATED_BYTES: &str = "kubefoundation_storage_estimated_bytes";
const REVISION_CURRENT: &str = "kubefoundation_revision_current";
const REVISION_COMPACTED: &str = "kubefoundation_revision_compacted";
const REVISION_RECLAIMED: &str = "kubefoundation_revision_reclaimed";
const COMPACTOR_RECLAIMED_BATCHES_TOTAL: &str = "kubefoundation_compactor_reclaimed_batches_total";
const WATCH_SESSIONS_ACTIVE: &str = "kubefoundation_watch_sessions_active";
const WATCHERS_ACTIVE: &str = "kubefoundation_watchers_active";
const WATCH_CACHE_BYTES: &str = "kubefoundation_watch_cache_bytes";
const WATCH_CACHE_ENTRIES: &str = "kubefoundation_watch_cache_entries";
const WATCH_CACHE_HEAD_REVISION: &str = "kubefoundation_watch_cache_head_revision";
const WATCH_CACHE_COMPACTED_REVISION: &str = "kubefoundation_watch_cache_compacted_revision";
const WATCH_EVENTS_SENT_TOTAL: &str = "kubefoundation_watch_events_sent_total";
const WATCH_SESSIONS_KILLED_TOTAL: &str = "kubefoundation_watch_sessions_killed_total";
const LEADER_IS_LEADER: &str = "kubefoundation_leader_is_leader";
const LEADER_EPOCH: &str = "kubefoundation_leader_epoch";
const LEADER_CHANGES_TOTAL: &str = "kubefoundation_leader_changes_total";
const LEADER_RENEW_DURATION_SECONDS: &str = "kubefoundation_leader_renew_duration_seconds";
const LEADER_LEASE_REMAINING_SECONDS: &str = "kubefoundation_leader_lease_remaining_seconds";
const LESSOR_REAPED_LEASES_TOTAL: &str = "kubefoundation_lessor_reaped_leases_total";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxOp {
    Range,
    RangeCounter,
    TxnCas,
    LeaseGrant,
    Compact,
    CompactReclaim,
    WatchHead,
    WatchPage,
    LeaseExpiredScan,
    LeaseReap,
    ReceiptGc,
    StorageStatus,
    ElectionMeta,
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
            TxOp::CompactReclaim => "compact_reclaim",
            TxOp::WatchHead => "watch_head",
            TxOp::WatchPage => "watch_page",
            TxOp::LeaseExpiredScan => "lease_expired_scan",
            TxOp::LeaseReap => "lease_reap",
            TxOp::ReceiptGc => "receipt_gc",
            TxOp::StorageStatus => "storage_status",
            TxOp::ElectionMeta => "election_meta",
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
                | TxOp::LeaseReap
                | TxOp::ReceiptGc
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxOutcome {
    Ok,
    Aborted,
    Timeout,
    LeadershipLost,
    Error,
}

impl TxOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            TxOutcome::Ok => "ok",
            TxOutcome::Aborted => "aborted",
            TxOutcome::Timeout => "timeout",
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
    FenceRetry,
}

impl RetryReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RetryReason::NotCommitted => "not_committed_1020",
            RetryReason::MaybeCommitted => "maybe_committed",
            RetryReason::Retryable => "retryable",
            RetryReason::FenceRetry => "fence_retry",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecoveryKind {
    Cas,
    Grant,
    Compact,
    Campaign,
}

impl RecoveryKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RecoveryKind::Cas => "cas",
            RecoveryKind::Grant => "grant",
            RecoveryKind::Compact => "compact",
            RecoveryKind::Campaign => "campaign",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecoveryOutcome {
    Committed,
    Aborted,
    LeadershipLost,
    Error,
}

impl RecoveryOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RecoveryOutcome::Committed => "committed",
            RecoveryOutcome::Aborted => "aborted",
            RecoveryOutcome::LeadershipLost => "leadership_lost",
            RecoveryOutcome::Error => "error",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaderTransition {
    Acquired,
    Lost,
    StepDown,
}

impl LeaderTransition {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            LeaderTransition::Acquired => "acquired",
            LeaderTransition::Lost => "lost",
            LeaderTransition::StepDown => "step_down",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RenewOutcome {
    Ok,
    Transient,
    Lost,
}

impl RenewOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RenewOutcome::Ok => "ok",
            RenewOutcome::Transient => "transient",
            RenewOutcome::Lost => "lost",
        }
    }
}

pub fn register_metric_descriptions() {
    describe_histogram!(
        TX_DURATION_SECONDS,
        Unit::Seconds,
        "End-to-end duration of a logical FDB transaction operation including retries"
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
        TX_BYTES_READ,
        Unit::Bytes,
        "Total bytes read across all attempts of a logical transaction operation"
    );
    describe_histogram!(
        TX_BYTES_WRITTEN,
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
    describe_counter!(
        COMMIT_UNKNOWN_TOTAL,
        Unit::Count,
        "Number of writes entering commit unknown recovery"
    );
    describe_counter!(
        COMMIT_RECOVERY_TOTAL,
        Unit::Count,
        "Outcome count of commit unknown recovery"
    );
    describe_gauge!(
        REQ_RECEIPT_INFLIGHT,
        Unit::Count,
        "Number of inflight request receipts tracked for recovery"
    );
    describe_gauge!(
        STORAGE_ESTIMATED_BYTES,
        Unit::Bytes,
        "Estimated logical size of the cluster subspace in FDB"
    );
    describe_gauge!(
        REVISION_CURRENT,
        Unit::Count,
        "Latest observed etcd revision"
    );
    describe_gauge!(
        REVISION_COMPACTED,
        Unit::Count,
        "Logical compact revision watermark"
    );
    describe_gauge!(
        REVISION_RECLAIMED,
        Unit::Count,
        "Latest revision reclaimed physically by compactor"
    );
    describe_counter!(
        COMPACTOR_RECLAIMED_BATCHES_TOTAL,
        Unit::Count,
        "Number of physical compaction batches processed"
    );
    describe_gauge!(
        WATCH_SESSIONS_ACTIVE,
        Unit::Count,
        "Number of active watch gRPC sessions"
    );
    describe_gauge!(
        WATCHERS_ACTIVE,
        Unit::Count,
        "Number of active watchers by state"
    );
    describe_gauge!(
        WATCH_CACHE_BYTES,
        Unit::Bytes,
        "Current memory bytes used by watch cache"
    );
    describe_gauge!(
        WATCH_CACHE_ENTRIES,
        Unit::Count,
        "Current number of events held in watch cache"
    );
    describe_gauge!(
        WATCH_CACHE_HEAD_REVISION,
        Unit::Count,
        "Head revision of watch cache"
    );
    describe_gauge!(
        WATCH_CACHE_COMPACTED_REVISION,
        Unit::Count,
        "Compacted watermark revision of watch cache"
    );
    describe_counter!(
        WATCH_EVENTS_SENT_TOTAL,
        Unit::Count,
        "Total watch events dispatched to sessions"
    );
    describe_counter!(
        WATCH_SESSIONS_KILLED_TOTAL,
        Unit::Count,
        "Total watch sessions forcefully terminated"
    );
    describe_gauge!(
        LEADER_IS_LEADER,
        Unit::Count,
        "Whether this node currently holds leadership (1) or standby (0)"
    );
    describe_gauge!(
        LEADER_EPOCH,
        Unit::Count,
        "Current observed or active leader epoch"
    );
    describe_counter!(
        LEADER_CHANGES_TOTAL,
        Unit::Count,
        "Total leadership state transitions"
    );
    describe_histogram!(
        LEADER_RENEW_DURATION_SECONDS,
        Unit::Seconds,
        "Duration of leader heartbeat renewal"
    );
    describe_gauge!(
        LEADER_LEASE_REMAINING_SECONDS,
        Unit::Seconds,
        "Remaining self-fence safety margin after leader heartbeat renewal"
    );
    describe_counter!(
        LESSOR_REAPED_LEASES_TOTAL,
        Unit::Count,
        "Total expired leases reaped"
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
    totals: &CounterMetrics,
    approx_size_bytes: Option<i64>,
) {
    let op_str = op.as_str();
    histogram!(TX_DURATION_SECONDS, "op" => op_str, "outcome" => outcome.as_str())
        .record(duration.as_secs_f64());
    histogram!(TX_ATTEMPTS, "op" => op_str).record(f64::from(attempts));
    histogram!(TX_BYTES_READ, "op" => op_str).record(totals.bytes_read as f64);
    histogram!(TX_BYTES_WRITTEN, "op" => op_str).record(totals.bytes_written as f64);
    if let Some(size) = approx_size_bytes.filter(|&s| s >= 0) {
        histogram!(TX_APPROX_SIZE_BYTES, "op" => op_str).record(size as f64);
    }
    record_cmd(op_str, "get", totals.call_get);
    record_cmd(op_str, "set", totals.call_set);
    record_cmd(op_str, "clear", totals.call_clear);
    record_cmd(op_str, "clear_range", totals.call_clear_range);
    record_cmd(op_str, "atomic", totals.call_atomic_op);
}

fn record_cmd(op: &'static str, cmd: &'static str, count: u64) {
    if count > 0 {
        counter!(TX_FDB_OPS_TOTAL, "op" => op, "cmd" => cmd).increment(count);
    }
}

pub(crate) fn record_main_thread_busyness(busyness: f64) {
    gauge!(FDB_CLIENT_MAIN_THREAD_BUSYNESS).set(busyness);
}

pub(crate) fn record_commit_unknown(kind: RecoveryKind) {
    counter!(COMMIT_UNKNOWN_TOTAL, "kind" => kind.as_str()).increment(1);
}

pub(crate) fn record_commit_recovery(kind: RecoveryKind, outcome: RecoveryOutcome) {
    counter!(COMMIT_RECOVERY_TOTAL, "kind" => kind.as_str(), "outcome" => outcome.as_str())
        .increment(1);
}

pub(crate) fn record_req_receipt_inflight(kind: &'static str, count: usize) {
    gauge!(REQ_RECEIPT_INFLIGHT, "kind" => kind).set(count as f64);
}

pub(crate) fn record_storage_status(revision: i64, bytes: i64) {
    gauge!(REVISION_CURRENT).set(revision as f64);
    gauge!(STORAGE_ESTIMATED_BYTES).set(bytes.max(0) as f64);
}

pub(crate) fn record_revision_current(revision: i64) {
    gauge!(REVISION_CURRENT).set(revision as f64);
}

pub(crate) fn record_compact_revisions(compacted: i64, reclaimed: i64) {
    gauge!(REVISION_COMPACTED).set(compacted as f64);
    gauge!(REVISION_RECLAIMED).set(reclaimed as f64);
}

pub(crate) fn record_compactor_batch(outcome: &'static str) {
    counter!(COMPACTOR_RECLAIMED_BATCHES_TOTAL, "outcome" => outcome).increment(1);
}

pub(crate) fn record_watch_snapshot(
    sessions: usize,
    syncing: usize,
    synced: usize,
    cache_bytes: usize,
    cache_entries: usize,
    head: i64,
    compacted: i64,
) {
    gauge!(WATCH_SESSIONS_ACTIVE).set(sessions as f64);
    gauge!(WATCHERS_ACTIVE, "state" => "syncing").set(syncing as f64);
    gauge!(WATCHERS_ACTIVE, "state" => "synced").set(synced as f64);
    gauge!(WATCH_CACHE_BYTES).set(cache_bytes as f64);
    gauge!(WATCH_CACHE_ENTRIES).set(cache_entries as f64);
    gauge!(WATCH_CACHE_HEAD_REVISION).set(head as f64);
    gauge!(WATCH_CACHE_COMPACTED_REVISION).set(compacted as f64);
}

pub(crate) fn record_watch_events_sent(count: usize) {
    if count > 0 {
        counter!(WATCH_EVENTS_SENT_TOTAL).increment(count as u64);
    }
}

pub(crate) fn record_watch_session_killed(reason: &'static str) {
    counter!(WATCH_SESSIONS_KILLED_TOTAL, "reason" => reason).increment(1);
}

pub(crate) fn record_leader_state(is_leader: bool, epoch: u64) {
    gauge!(LEADER_IS_LEADER).set(if is_leader { 1.0 } else { 0.0 });
    gauge!(LEADER_EPOCH).set(epoch as f64);
}

pub(crate) fn record_leader_transition(transition: LeaderTransition) {
    counter!(LEADER_CHANGES_TOTAL, "transition" => transition.as_str()).increment(1);
}

pub(crate) fn record_leader_renew(duration: Duration, outcome: RenewOutcome, remaining: Duration) {
    histogram!(LEADER_RENEW_DURATION_SECONDS, "outcome" => outcome.as_str())
        .record(duration.as_secs_f64());
    gauge!(LEADER_LEASE_REMAINING_SECONDS).set(remaining.as_secs_f64());
}

pub(crate) fn record_lessor_reap(outcome: &'static str) {
    counter!(LESSOR_REAPED_LEASES_TOTAL, "outcome" => outcome).increment(1);
}
