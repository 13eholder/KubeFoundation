use std::time::Duration;

use metrics::{
    Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirtyReason {
    UnknownCommit,
    Stall,
    BufferOffload,
}

impl DirtyReason {
    pub(super) const ALL: [Self; 3] = [Self::UnknownCommit, Self::Stall, Self::BufferOffload];

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::UnknownCommit => "unknown_commit",
            Self::Stall => "stall",
            Self::BufferOffload => "buffer_offload",
        }
    }
}

const WATCH_SESSIONS_ACTIVE: &str = "kubefoundation_watch_sessions_active";
const WATCHERS_ACTIVE: &str = "kubefoundation_watchers_active";
const WATCH_HEAD_REVISION: &str = "kubefoundation_watch_head_revision";
const WATCH_COMPACT_REVISION: &str = "kubefoundation_watch_compact_revision";
const WATCH_EVENTS_SENT_TOTAL: &str = "kubefoundation_watch_events_sent_total";
const WATCH_LAGGED_RESYNC_TOTAL: &str = "kubefoundation_watch_lagged_resync_total";
const WATCH_SESSIONS_KILLED_TOTAL: &str = "kubefoundation_watch_sessions_killed_total";
const WATCH_COMMIT_TO_PUBLISH_SECONDS: &str = "kubefoundation_watch_commit_to_publish_seconds";
const WATCH_BARRIER_TOTAL: &str = "kubefoundation_watch_barrier_total";
const WATCH_BUFFER_BYTES: &str = "kubefoundation_watch_buffer_bytes";
const WATCH_BUFFER_LAG_SECONDS: &str = "kubefoundation_watch_buffer_lag_seconds";
const WATCH_RECENT_LOOKUPS_TOTAL: &str = "kubefoundation_watch_recent_lookups_total";
const WATCH_RECENT_BYTES: &str = "kubefoundation_watch_recent_bytes";
const WATCH_RECENT_WINDOW_SECONDS: &str = "kubefoundation_watch_recent_window_seconds";
const WATCH_CHANGE_LOG_BYTES: &str = "kubefoundation_watch_change_log_bytes";
const WATCH_CHANGE_LOG_LOOKUPS_TOTAL: &str = "kubefoundation_watch_change_log_lookups_total";
const WATCH_SYNC_INFLIGHT: &str = "kubefoundation_watch_sync_inflight";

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
        "Head revision published by watch publisher"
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
    describe_histogram!(
        WATCH_COMMIT_TO_PUBLISH_SECONDS,
        Unit::Seconds,
        "Latency from write commit to watch page publication"
    );
    describe_counter!(
        WATCH_BARRIER_TOTAL,
        Unit::Count,
        "Total watch publisher recovery barriers by reason"
    );
    for reason in DirtyReason::ALL {
        counter!(WATCH_BARRIER_TOTAL, "reason" => reason.as_str()).increment(0);
    }
    describe_gauge!(
        WATCH_BUFFER_BYTES,
        Unit::Bytes,
        "Buffered committed watch bytes waiting to publish"
    );
    describe_gauge!(
        WATCH_BUFFER_LAG_SECONDS,
        Unit::Seconds,
        "Age of oldest buffered watch batch"
    );
    describe_counter!(
        WATCH_RECENT_LOOKUPS_TOTAL,
        Unit::Count,
        "Total watch recent page buffer lookups by result"
    );
    describe_gauge!(
        WATCH_RECENT_BYTES,
        Unit::Bytes,
        "Current bytes occupied by watch recent page ring"
    );
    describe_gauge!(
        WATCH_RECENT_WINDOW_SECONDS,
        Unit::Seconds,
        "Age window covered by watch recent page buffer"
    );
    describe_gauge!(
        WATCH_CHANGE_LOG_BYTES,
        Unit::Bytes,
        "Current bytes occupied by watch change log cache"
    );
    describe_counter!(
        WATCH_CHANGE_LOG_LOOKUPS_TOTAL,
        Unit::Count,
        "Total watch change log cache lookups by result"
    );
    describe_gauge!(
        WATCH_SYNC_INFLIGHT,
        Unit::Count,
        "Number of watch historical sync requests currently holding global concurrency permits"
    );
}

pub(crate) struct WatchSnapshot {
    pub(crate) sessions: usize,
    pub(crate) syncing: usize,
    pub(crate) synced: usize,
    pub(crate) head: i64,
    pub(crate) compact: i64,
    pub(crate) buffer_bytes: usize,
    pub(crate) buffer_lag: Duration,
    pub(crate) recent_bytes: usize,
    pub(crate) recent_window: Duration,
    pub(crate) change_log_bytes: usize,
    pub(crate) sync_inflight: usize,
}

pub(crate) fn record_watch_snapshot(snapshot: WatchSnapshot) {
    gauge!(WATCH_SESSIONS_ACTIVE).set(snapshot.sessions as f64);
    gauge!(WATCHERS_ACTIVE, "state" => "syncing").set(snapshot.syncing as f64);
    gauge!(WATCHERS_ACTIVE, "state" => "synced").set(snapshot.synced as f64);
    gauge!(WATCH_HEAD_REVISION).set(snapshot.head as f64);
    gauge!(WATCH_COMPACT_REVISION).set(snapshot.compact as f64);
    gauge!(WATCH_BUFFER_BYTES).set(snapshot.buffer_bytes as f64);
    gauge!(WATCH_BUFFER_LAG_SECONDS).set(snapshot.buffer_lag.as_secs_f64());
    gauge!(WATCH_RECENT_BYTES).set(snapshot.recent_bytes as f64);
    gauge!(WATCH_RECENT_WINDOW_SECONDS).set(snapshot.recent_window.as_secs_f64());
    gauge!(WATCH_CHANGE_LOG_BYTES).set(snapshot.change_log_bytes as f64);
    gauge!(WATCH_SYNC_INFLIGHT).set(snapshot.sync_inflight as f64);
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

pub(crate) fn record_watch_commit_to_publish(duration: Duration) {
    histogram!(WATCH_COMMIT_TO_PUBLISH_SECONDS).record(duration.as_secs_f64());
}

pub(crate) fn record_watch_barrier(reason: DirtyReason) {
    counter!(WATCH_BARRIER_TOTAL, "reason" => reason.as_str()).increment(1);
}

pub(crate) fn record_watch_recent_lookup(hit: bool) {
    let result = if hit { "hit" } else { "miss" };
    counter!(WATCH_RECENT_LOOKUPS_TOTAL, "result" => result).increment(1);
}

pub(crate) fn record_watch_change_log_lookup(result: &'static str) {
    counter!(WATCH_CHANGE_LOG_LOOKUPS_TOTAL, "result" => result).increment(1);
}
