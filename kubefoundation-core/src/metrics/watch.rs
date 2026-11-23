use metrics::{Unit, counter, describe_counter, describe_gauge, gauge};

const WATCH_SESSIONS_ACTIVE: &str = "kubefoundation_watch_sessions_active";
const WATCHERS_ACTIVE: &str = "kubefoundation_watchers_active";
const WATCH_HEAD_REVISION: &str = "kubefoundation_watch_head_revision";
const WATCH_COMPACT_REVISION: &str = "kubefoundation_watch_compact_revision";
const WATCH_EVENTS_SENT_TOTAL: &str = "kubefoundation_watch_events_sent_total";
const WATCH_LAGGED_RESYNC_TOTAL: &str = "kubefoundation_watch_lagged_resync_total";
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
        WATCH_HEAD_REVISION,
        Unit::Count,
        "Head revision published by watch tailer"
    );
    describe_gauge!(
        WATCH_COMPACT_REVISION,
        Unit::Count,
        "Cached compact revision observed by watch"
    );
    describe_counter!(
        WATCH_EVENTS_SENT_TOTAL,
        Unit::Count,
        "Total watch events dispatched to sessions"
    );
    describe_counter!(
        WATCH_LAGGED_RESYNC_TOTAL,
        Unit::Count,
        "Total lagged synced watchers downgraded to historical resync"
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
    head: i64,
    compact: i64,
) {
    gauge!(WATCH_SESSIONS_ACTIVE).set(sessions as f64);
    gauge!(WATCHERS_ACTIVE, "state" => "syncing").set(syncing as f64);
    gauge!(WATCHERS_ACTIVE, "state" => "synced").set(synced as f64);
    gauge!(WATCH_HEAD_REVISION).set(head as f64);
    gauge!(WATCH_COMPACT_REVISION).set(compact as f64);
}

pub(crate) fn record_watch_events_sent(count: usize) {
    if count > 0 {
        counter!(WATCH_EVENTS_SENT_TOTAL).increment(count as u64);
    }
}

pub(crate) fn record_watch_lagged_resync(count: usize) {
    if count > 0 {
        counter!(WATCH_LAGGED_RESYNC_TOTAL).increment(count as u64);
    }
}

pub(crate) fn record_watch_session_killed(reason: &'static str) {
    counter!(WATCH_SESSIONS_KILLED_TOTAL, "reason" => reason).increment(1);
}
