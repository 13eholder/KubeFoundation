use std::time::Duration;

use metrics::{
    Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};

const RANGE_PAGE_COUNT_CACHE_LOOKUPS_TOTAL: &str =
    "kubefoundation_range_page_count_cache_lookups_total";
const RANGE_SCANS_TOTAL: &str = "kubefoundation_range_scans_total";
const RANGE_SCAN_DURATION_SECONDS: &str = "kubefoundation_range_scan_duration_seconds";
const RANGE_HISTORICAL_READS_TOTAL: &str = "kubefoundation_range_historical_reads_total";
const RANGE_TOMBSTONES_TOTAL: &str = "kubefoundation_range_tombstones_total";
const RANGE_GET_RANGE_CALLS_TOTAL: &str = "kubefoundation_range_get_range_calls_total";
const RANGE_SPLITS_TOTAL: &str = "kubefoundation_range_splits_total";
const RANGE_SPLIT_SUBRANGES_TOTAL: &str = "kubefoundation_range_split_subranges_total";
const VALUE_CACHE_LOOKUPS_TOTAL: &str = "kubefoundation_value_cache_lookups_total";
const VALUE_CACHE_BYTES: &str = "kubefoundation_value_cache_bytes";
const COMMIT_HINT_PREFETCHES_TOTAL: &str = "kubefoundation_commit_hint_prefetches_total";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RangeScanMode {
    Point,
    FastCount,
    Bounded,
    PageTail,
    Unbounded,
}

impl RangeScanMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RangeScanMode::Point => "point",
            RangeScanMode::FastCount => "fast_count",
            RangeScanMode::Bounded => "bounded",
            RangeScanMode::PageTail => "page_tail",
            RangeScanMode::Unbounded => "unbounded",
        }
    }
}

pub(super) fn register_descriptions() {
    describe_counter!(
        RANGE_PAGE_COUNT_CACHE_LOOKUPS_TOTAL,
        Unit::Count,
        "Total page count cache lookups by result"
    );
    describe_counter!(
        RANGE_SCANS_TOTAL,
        Unit::Count,
        "Total range operations by scan mode"
    );
    describe_histogram!(
        RANGE_SCAN_DURATION_SECONDS,
        Unit::Seconds,
        "End-to-end range operation duration by scan mode"
    );
    describe_counter!(
        RANGE_HISTORICAL_READS_TOTAL,
        Unit::Count,
        "Total historical version lookups during range operations"
    );
    describe_counter!(
        RANGE_TOMBSTONES_TOTAL,
        Unit::Count,
        "Total tombstones encountered during range scans"
    );
    describe_counter!(
        RANGE_GET_RANGE_CALLS_TOTAL,
        Unit::Count,
        "Total FDB get_range calls executed during range operations"
    );
    describe_counter!(
        RANGE_SPLITS_TOTAL,
        Unit::Count,
        "Total FDB get_range_split_points calls during range scans"
    );
    describe_counter!(
        RANGE_SPLIT_SUBRANGES_TOTAL,
        Unit::Count,
        "Total subranges produced by FDB get_range_split_points during range scans"
    );
    describe_counter!(
        VALUE_CACHE_LOOKUPS_TOTAL,
        Unit::Count,
        "Total MVCC value cache lookups by result"
    );
    describe_gauge!(
        VALUE_CACHE_BYTES,
        Unit::Bytes,
        "Current byte weight occupied by MVCC value cache"
    );
    describe_counter!(
        COMMIT_HINT_PREFETCHES_TOTAL,
        Unit::Count,
        "Total MVCC commit hint speculative prefetches by result"
    );
}

pub(crate) fn record_page_count_lookup(hit: bool) {
    let result = if hit { "hit" } else { "miss" };
    counter!(RANGE_PAGE_COUNT_CACHE_LOOKUPS_TOTAL, "result" => result).increment(1);
}

pub(crate) fn record_range_scan(mode: RangeScanMode, duration: Duration) {
    let mode_str = mode.as_str();
    counter!(RANGE_SCANS_TOTAL, "mode" => mode_str).increment(1);
    histogram!(RANGE_SCAN_DURATION_SECONDS, "mode" => mode_str).record(duration.as_secs_f64());
}

pub(crate) fn record_range_historical_read() {
    counter!(RANGE_HISTORICAL_READS_TOTAL).increment(1);
}

pub(crate) fn record_range_tombstone() {
    counter!(RANGE_TOMBSTONES_TOTAL).increment(1);
}

pub(crate) fn record_range_get_range() {
    counter!(RANGE_GET_RANGE_CALLS_TOTAL).increment(1);
}

pub(crate) fn record_range_split(subranges: usize) {
    counter!(RANGE_SPLITS_TOTAL).increment(1);
    counter!(RANGE_SPLIT_SUBRANGES_TOTAL).increment(subranges as u64);
}

pub(crate) fn record_value_cache_lookup(hit: bool) {
    let result = if hit { "hit" } else { "miss" };
    counter!(VALUE_CACHE_LOOKUPS_TOTAL, "result" => result).increment(1);
}

pub(crate) fn record_value_cache_bytes(bytes: u64) {
    gauge!(VALUE_CACHE_BYTES).set(bytes as f64);
}

pub(crate) fn record_commit_hint_prefetch(result: &'static str) {
    counter!(COMMIT_HINT_PREFETCHES_TOTAL, "result" => result).increment(1);
}
