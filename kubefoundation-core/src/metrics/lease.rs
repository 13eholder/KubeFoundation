use metrics::{Unit, counter, describe_counter};

const LESSOR_REAPED_LEASES_TOTAL: &str = "kubefoundation_lessor_reaped_leases_total";

pub(super) fn register_descriptions() {
    describe_counter!(
        LESSOR_REAPED_LEASES_TOTAL,
        Unit::Count,
        "Total expired leases reaped"
    );
}

pub(crate) fn record_lessor_reap(outcome: &'static str) {
    counter!(LESSOR_REAPED_LEASES_TOTAL, "outcome" => outcome).increment(1);
}
