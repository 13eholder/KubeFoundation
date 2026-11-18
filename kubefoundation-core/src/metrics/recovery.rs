use metrics::{Unit, counter, describe_counter, describe_gauge, gauge};

const COMMIT_UNKNOWN_TOTAL: &str = "kubefoundation_commit_unknown_total";
const COMMIT_RECOVERY_TOTAL: &str = "kubefoundation_commit_recovery_total";
const REQ_RECEIPT_INFLIGHT: &str = "kubefoundation_req_receipt_inflight";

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

pub(super) fn register_descriptions() {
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
