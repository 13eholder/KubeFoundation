use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::Instant as TokioInstant;

use super::Watcher;
use crate::Error;
use crate::command::{Event, event_bytes};
use crate::metrics::{record_watch_barrier, record_watch_commit_to_publish};
use crate::mvcc::{CommitBatch, DirtyKind, PublisherAction, WatchPage};

const PUBLISH_TURN_BUDGET: usize = 16;

pub(crate) async fn run(watcher: Arc<Watcher>) -> Result<(), Error> {
    let mut stop = watcher.subscribe_stop();
    if *stop.borrow() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = publish_loop(&watcher) => result,
    }
}

async fn publish_loop(watcher: &Watcher) -> Result<(), Error> {
    let mut stop = watcher.subscribe_stop();
    let mut progress_rx = watcher.subscribe_progress_target();
    let status = watcher.mvcc.commit_status();
    let notify = status.notify();
    let page_bytes = watcher.config.page_bytes;
    let batch_window = Duration::from_millis(watcher.config.publish_batch_ms);
    let barrier_delay = Duration::from_millis(watcher.config.publish_barrier_ms);
    let snapshot_interval = Duration::from_millis(watcher.config.poll_interval_ms);
    let mut batch_deadline: Option<TokioInstant> = None;
    let mut turn_pages = 0usize;
    let mut last_snapshot = Instant::now();
    let mut snapshot_ticks = tokio::time::interval(snapshot_interval);
    snapshot_ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    watcher.record_snapshot();
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        if last_snapshot.elapsed() >= snapshot_interval {
            watcher.record_snapshot();
            last_snapshot = Instant::now();
        }
        let progress_target = *progress_rx.borrow_and_update();
        let allow_partial =
            batch_window.is_zero() || batch_deadline.is_some_and(|d| TokioInstant::now() >= d);

        match status.poll_action(page_bytes, progress_target, barrier_delay, allow_partial) {
            PublisherAction::Publish { batches, bytes } => {
                batch_deadline = None;
                publish_batches(watcher, batches, bytes).await?;
                turn_pages += 1;
                if turn_pages >= PUBLISH_TURN_BUDGET {
                    turn_pages = 0;
                    tokio::task::yield_now().await;
                }
            }
            PublisherAction::Recover {
                snapshot_gen,
                kind,
                reason,
                from_head,
            } => {
                batch_deadline = None;
                turn_pages = 0;
                record_watch_barrier(reason.as_str());
                recover_dirty(watcher, snapshot_gen, kind, from_head).await?;
            }
            PublisherAction::AdvanceProgress { target } => {
                batch_deadline = None;
                turn_pages = 0;
                watcher.publish(WatchPage {
                    events: Vec::new(),
                    revision: target,
                    compact_revision: watcher.mvcc.cached_compact_revision(),
                    has_prev_kv: true,
                });
            }
            PublisherAction::WaitBatch { first_at } => {
                turn_pages = 0;
                let deadline = *batch_deadline
                    .get_or_insert_with(|| TokioInstant::from_std(first_at) + batch_window);
                tokio::select! {
                    biased;
                    _ = stop.changed() => return Ok(()),
                    _ = progress_rx.changed() => {}
                    _ = notify.notified() => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                    _ = snapshot_ticks.tick() => {
                        watcher.record_snapshot();
                        last_snapshot = Instant::now();
                    }
                }
            }
            PublisherAction::WaitUntil(deadline) => {
                turn_pages = 0;
                batch_deadline = None;
                tokio::select! {
                    biased;
                    _ = stop.changed() => return Ok(()),
                    _ = progress_rx.changed() => {}
                    _ = notify.notified() => {}
                    _ = tokio::time::sleep_until(TokioInstant::from_std(deadline)) => {}
                    _ = snapshot_ticks.tick() => {
                        watcher.record_snapshot();
                        last_snapshot = Instant::now();
                    }
                }
            }
            PublisherAction::Wait => {
                turn_pages = 0;
                batch_deadline = None;
                tokio::select! {
                    biased;
                    _ = stop.changed() => return Ok(()),
                    _ = progress_rx.changed() => {}
                    _ = notify.notified() => {}
                    _ = snapshot_ticks.tick() => {
                        watcher.record_snapshot();
                        last_snapshot = Instant::now();
                    }
                }
            }
        }
    }
}

async fn publish_batches(
    watcher: &Watcher,
    mut batches: Vec<CommitBatch>,
    drained_bytes: usize,
) -> Result<(), Error> {
    let need_prev_kv = watcher.needs_prev_kv();
    let compact = watcher
        .mvcc
        .hydrate_commit_batches(&mut batches, need_prev_kv)
        .await?;

    let min_rev = batches.first().map_or(0, |b| b.revision);
    let max_rev = batches.last().map_or(0, |b| b.revision);

    if min_rev < compact {
        watcher.publish(WatchPage {
            events: Vec::new(),
            revision: compact - 1,
            compact_revision: compact,
            has_prev_kv: need_prev_kv,
        });
    }

    let page_bytes = watcher.config.page_bytes;
    let mut chunk_events: Vec<Event> = Vec::new();
    let mut chunk_bytes = 0usize;
    let mut chunk_rev = 0i64;

    for batch in batches {
        record_watch_commit_to_publish(batch.committed_at.elapsed());
        if batch.revision < compact {
            continue;
        }
        let batch_rev = batch.revision;
        let batch_size: usize = batch
            .events
            .iter()
            .map(|(event, _)| event_bytes(event))
            .sum();
        if !chunk_events.is_empty() && chunk_bytes + batch_size > page_bytes {
            watcher.publish(WatchPage {
                events: std::mem::take(&mut chunk_events),
                revision: chunk_rev,
                compact_revision: compact,
                has_prev_kv: need_prev_kv,
            });
            chunk_bytes = 0;
        }
        chunk_bytes += batch_size;
        chunk_rev = batch_rev;
        chunk_events.extend(batch.events.into_iter().map(|(event, _)| event));
    }
    if !chunk_events.is_empty() {
        watcher.publish(WatchPage {
            events: chunk_events,
            revision: chunk_rev,
            compact_revision: compact,
            has_prev_kv: need_prev_kv,
        });
    }

    let published_rev = max_rev.max(compact - 1);
    watcher
        .mvcc
        .commit_status()
        .finish_drain(published_rev, drained_bytes);
    Ok(())
}

async fn recover_dirty(
    watcher: &Watcher,
    snapshot_gen: u64,
    kind: DirtyKind,
    from_head: i64,
) -> Result<(), Error> {
    let target_v = match kind {
        DirtyKind::NeedBarrier => watcher.mvcc.conflict_barrier_revision().await?,
        DirtyKind::SweepOnly => watcher.mvcc.current_revision().await?,
    };
    let mut cursor = from_head + 1;
    while cursor <= target_v {
        let need_prev_kv = watcher.needs_prev_kv();
        let page = watcher
            .mvcc
            .change_page(cursor, target_v, None, need_prev_kv, watcher.page_limit())
            .await?;
        watcher.mvcc.update_cache_from_page(&page);
        let swept = page.revision;
        watcher.publish(page);
        if swept < cursor {
            break;
        }
        cursor = swept + 1;
    }
    watcher.mvcc.commit_status().finish_recovery(
        snapshot_gen,
        target_v,
        kind == DirtyKind::NeedBarrier,
    );
    Ok(())
}
