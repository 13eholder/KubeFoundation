// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use metrics::{
    Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};

const LEADER_IS_LEADER: &str = "kubefoundation_leader_is_leader";
const LEADER_EPOCH: &str = "kubefoundation_leader_epoch";
const LEADER_CHANGES_TOTAL: &str = "kubefoundation_leader_changes_total";
const LEADER_RENEW_DURATION_SECONDS: &str = "kubefoundation_leader_renew_duration_seconds";
const LEADER_LEASE_REMAINING_SECONDS: &str = "kubefoundation_leader_lease_remaining_seconds";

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

pub(super) fn register_descriptions() {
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
