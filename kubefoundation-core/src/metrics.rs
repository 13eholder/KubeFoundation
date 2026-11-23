mod leader;
mod lease;
mod recovery;
mod storage;
mod tx;
mod watch;

pub(crate) use leader::{
    LeaderTransition, RenewOutcome, record_leader_renew, record_leader_state,
    record_leader_transition,
};
pub(crate) use lease::record_lessor_reap;
pub(crate) use recovery::{
    RecoveryKind, RecoveryOutcome, record_commit_recovery, record_commit_unknown,
    record_req_receipt_inflight,
};
pub(crate) use storage::{
    record_compact_revisions, record_compactor_batch, record_revision_current,
    record_storage_status,
};
pub(crate) use tx::{
    RetryReason, TxOp, TxOutcome, record_main_thread_busyness, record_tx_finish, record_tx_retry,
};
pub(crate) use watch::{
    record_watch_events_sent, record_watch_lagged_resync, record_watch_session_killed,
    record_watch_snapshot,
};

pub fn register_metric_descriptions() {
    tx::register_descriptions();
    recovery::register_descriptions();
    storage::register_descriptions();
    watch::register_descriptions();
    leader::register_descriptions();
    lease::register_descriptions();
}
