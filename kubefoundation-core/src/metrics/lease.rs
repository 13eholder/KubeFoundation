// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use metrics::{Unit, counter, describe_counter};

const LESSOR_REAPED_LEASES_TOTAL: &str = "kubefoundation_lessor_reaped_leases_total";

pub(super) fn register_descriptions() {
    describe_counter!(
        LESSOR_REAPED_LEASES_TOTAL,
        Unit::Count,
        "Total expired leases reaped"
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReapOutcome {
    Ok,
    Error,
}

impl ReapOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ReapOutcome::Ok => "ok",
            ReapOutcome::Error => "error",
        }
    }
}

pub(crate) fn record_lessor_reap(outcome: ReapOutcome) {
    counter!(LESSOR_REAPED_LEASES_TOTAL, "outcome" => outcome.as_str()).increment(1);
}
