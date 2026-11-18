use metrics::{Unit, counter, describe_counter, describe_gauge, gauge};

const WATCH_SESSIONS_ACTIVE: &str = "kubefoundation_watch_sessions_active";
const WATCHERS_ACTIVE: &str = "kubefoundation_watchers_active";
const WATCH_CACHE_BYTES: &str = "kubefoundation_watch_cache_bytes";
const WATCH_CACHE_ENTRIES: &str = "kubefoundation_watch_cache_entries";
const WATCH_CACHE_HEAD_REVISION: &str = "kubefoundation_watch_cache_head_revision";
const WATCH_CACHE_COMPACTED_REVISION: &str = "kubefoundation_watch_cache_compacted_revision";
const WATCH_EVENTS_SENT_TOTAL: &str = "kubefoundation_watch_events_sent_total";
const WATCH_SESSIONS_KILLED_TOTAL: &str = "kubefoundation_watch_sessions_killed_total";

pub(super) fn register_descriptions() {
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
