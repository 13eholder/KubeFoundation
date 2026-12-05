use std::sync::Arc;
use std::time::Duration;

use super::Watcher;
use crate::command::{ChangePage, Event};
use crate::commit::{CommitAction, CommitBatch, DirtyReason};
use crate::metrics::{record_watch_barrier, record_watch_commit_to_publish};
use crate::mvcc::ChangeScanState;
use crate::{Error, util};

const PUBLISH_TURN_BUDGET: usize = 16;

pub(crate) async fn run(watcher: Arc<Watcher>) -> Result<(), Error> {
    util::run_until_stop(watcher.subscribe_stop(), async {
        tokio::select! {
            result = publish_loop(&watcher) => result,
            result = periodic_progress_loop(&watcher) => result,
            _ = snapshot_loop(&watcher) => Ok(()),
        }
    })
    .await
}

async fn periodic_progress_loop(watcher: &Watcher) -> Result<(), Error> {
    let interval = Duration::from_millis(watcher.config.progress_interval_ms);
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        if !watcher.has_progress_notify_watchers() {
            continue;
        }
        match watcher.mvcc.current_revision().await {
            Ok(target) => {
                watcher.request_periodic_progress(target);
            }
            Err(err) if err.is_transient() => {
                tracing::warn!("publisher periodic progress read failed, retrying: {err}");
                tokio::time::sleep(util::BG_RETRY_BACKOFF).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn snapshot_loop(watcher: &Watcher) {
    let interval = Duration::from_millis(watcher.config.metrics_interval_ms);
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        watcher.record_snapshot();
    }
}

async fn publish_loop(watcher: &Watcher) -> Result<(), Error> {
    let tracker = watcher.commit_tracker();
    let notify = tracker.notify();
    let page_bytes = watcher.config.page_bytes;
    let stall_delay = Duration::from_millis(watcher.config.publish_stall_ms);
    let mut turn_pages = 0usize;

    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        match tracker.poll_action(page_bytes, stall_delay) {
            CommitAction::Publish { batches } => {
                publish_batches(watcher, batches);
                turn_pages += 1;
                if turn_pages >= PUBLISH_TURN_BUDGET {
                    turn_pages = 0;
                    tokio::task::yield_now().await;
                }
            }
            CommitAction::Recover { reason, from_head } => {
                turn_pages = 0;
                record_watch_barrier(reason);
                recover_dirty(watcher, reason, from_head).await?;
            }
            CommitAction::AdvanceProgress { target } => {
                turn_pages = 0;
                let periodic = tracker.take_periodic_if_reached(target);
                watcher.publish(ChangePage {
                    events: Vec::new(),
                    revision: target,
                    compact_revision: watcher.mvcc.cached_compact_revision(),
                    compacted: false,
                    periodic_progress: periodic,
                });
                tracker.advance_head(target, true);
            }
            CommitAction::WaitUntil(deadline) => {
                turn_pages = 0;
                tokio::select! {
                    biased;
                    _ = &mut notified => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
            CommitAction::Wait => {
                turn_pages = 0;
                notified.await;
            }
        }
    }
}

fn publish_batches(watcher: &Watcher, batches: Vec<CommitBatch>) {
    if batches.is_empty() {
        return;
    }
    let tracker = watcher.commit_tracker();
    let compact = watcher.mvcc.cached_compact_revision();
    let min_rev = batches.first().expect("nonempty batches").revision;
    let max_rev = batches.last().expect("nonempty batches").revision;
    let published_rev = max_rev.max(compact - 1);
    let periodic = tracker.take_periodic_if_reached(published_rev);

    let mut events: Vec<Event> = Vec::new();
    let mut page_rev = 0i64;
    for batch in batches {
        record_watch_commit_to_publish(batch.committed_at.elapsed());
        if batch.revision < compact {
            continue;
        }
        page_rev = batch.revision;
        events.extend(batch.events);
    }

    if min_rev < compact {
        watcher.publish(ChangePage {
            events: Vec::new(),
            revision: compact - 1,
            compact_revision: compact,
            compacted: true,
            periodic_progress: events.is_empty() && periodic,
        });
    }

    if !events.is_empty() {
        watcher.publish(ChangePage {
            events,
            revision: page_rev,
            compact_revision: compact,
            compacted: false,
            periodic_progress: periodic,
        });
    }

    tracker.finish_drain(published_rev);
}

async fn recover_dirty(
    watcher: &Watcher,
    reason: DirtyReason,
    from_head: i64,
) -> Result<(), Error> {
    let raw_target = loop {
        let res = match reason {
            DirtyReason::UnknownCommit => watcher.mvcc.conflict_barrier_revision().await,
            DirtyReason::Stall | DirtyReason::BufferOffload => {
                watcher.mvcc.current_revision().await
            }
        };
        match res {
            Ok(target) => break target,
            Err(err) if err.is_transient() => {
                tracing::warn!("publisher recovery target read failed, retrying: {err}");
                tokio::time::sleep(util::BG_RETRY_BACKOFF).await;
            }
            Err(err) => return Err(err),
        }
    };
    let target_v = raw_target.max(from_head);
    let tracker = watcher.commit_tracker();
    let mut scan_state = ChangeScanState::default();
    let mut cursor = from_head + 1;
    let mut swept_to = from_head;
    while cursor <= target_v {
        let mut page = match watcher
            .mvcc
            .change_page(
                cursor,
                target_v,
                None,
                true,
                watcher.page_limit(),
                &mut scan_state,
            )
            .await
        {
            Ok(page) => page,
            Err(err) if err.is_transient() => {
                tracing::warn!("publisher recovery page failed, retrying: {err}");
                tokio::time::sleep(util::BG_RETRY_BACKOFF).await;
                continue;
            }
            Err(err) => return Err(err),
        };
        let swept = page.revision;
        if swept < cursor {
            return Err(Error::Internal("change page made no progress".into()));
        }
        page.periodic_progress = tracker.take_periodic_if_reached(swept);
        watcher.publish(page);
        tracker.advance_head(swept, false);
        swept_to = swept;
        cursor = swept + 1;
    }
    if tracker.take_periodic_if_reached(target_v) {
        watcher.publish(ChangePage {
            events: Vec::new(),
            revision: target_v,
            compact_revision: watcher.mvcc.cached_compact_revision(),
            compacted: false,
            periodic_progress: true,
        });
    }
    tracker.finish_recovery(swept_to, target_v);
    Ok(())
}
