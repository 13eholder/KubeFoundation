// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use metrics::{Unit, counter, describe_counter, describe_gauge, gauge};

const STORAGE_ESTIMATED_BYTES: &str = "kubefoundation_storage_estimated_bytes";
const REVISION_CURRENT: &str = "kubefoundation_revision_current";
const REVISION_COMPACTED: &str = "kubefoundation_revision_compacted";
const REVISION_RECLAIMED: &str = "kubefoundation_revision_reclaimed";
const COMPACTOR_LAG_REVISIONS: &str = "kubefoundation_compactor_lag_revisions";
const COMPACTOR_PACER_BYPASS: &str = "kubefoundation_compactor_pacer_bypass";
const COMPACTOR_RECLAIMED_BATCHES_TOTAL: &str = "kubefoundation_compactor_reclaimed_batches_total";

pub(super) fn register_descriptions() {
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
    describe_gauge!(
        COMPACTOR_LAG_REVISIONS,
        Unit::Count,
        "Revision gap between logical compact watermark and physical reclaim progress"
    );
    describe_gauge!(
        COMPACTOR_PACER_BYPASS,
        Unit::Count,
        "Whether compactor pacer is bypassed due to lag (1) or active (0)"
    );
    describe_counter!(
        COMPACTOR_RECLAIMED_BATCHES_TOTAL,
        Unit::Count,
        "Number of physical compaction batches processed"
    );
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
    gauge!(COMPACTOR_LAG_REVISIONS).set(compacted.saturating_sub(reclaimed).max(0) as f64);
}

pub(crate) fn record_compactor_pacer_bypass(bypass: bool) {
    gauge!(COMPACTOR_PACER_BYPASS).set(if bypass { 1.0 } else { 0.0 });
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReclaimOutcome {
    Ok,
    Error,
}

impl ReclaimOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ReclaimOutcome::Ok => "ok",
            ReclaimOutcome::Error => "error",
        }
    }
}

pub(crate) fn record_compactor_batch(outcome: ReclaimOutcome) {
    counter!(COMPACTOR_RECLAIMED_BATCHES_TOTAL, "outcome" => outcome.as_str()).increment(1);
}
