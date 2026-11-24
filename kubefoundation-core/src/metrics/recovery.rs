use metrics::{Unit, counter, describe_counter};

const COMMIT_UNKNOWN_TOTAL: &str = "kubefoundation_commit_unknown_total";
const COMMIT_RECOVERY_TOTAL: &str = "kubefoundation_commit_recovery_total";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecoveryOutcome {
    Committed,
    Aborted,
    Timeout,
    Error,
}

impl RecoveryOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RecoveryOutcome::Committed => "committed",
            RecoveryOutcome::Aborted => "aborted",
            RecoveryOutcome::Timeout => "timeout",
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
}

pub(crate) fn record_campaign_unknown() {
    counter!(COMMIT_UNKNOWN_TOTAL, "kind" => "campaign").increment(1);
}

pub(crate) fn record_campaign_recovery(outcome: RecoveryOutcome) {
    counter!(COMMIT_RECOVERY_TOTAL, "kind" => "campaign", "outcome" => outcome.as_str())
        .increment(1);
}
