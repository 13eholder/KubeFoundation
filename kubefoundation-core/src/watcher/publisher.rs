use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use super::Watcher;
use super::cache::ValueCache;
use crate::command::{ChangePage, Event, EventType, KeyValue, PrevValueRef, event_bytes};
use crate::commit::{CommitAction, CommitBatch, DirtyReason};
use crate::metrics::{
    record_watch_barrier, record_watch_cache_lookup, record_watch_commit_to_publish,
};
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
                if target > watcher.head() {
                    watcher.request_progress(target);
                }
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
    let mut progress_rx = watcher.subscribe_progress_target();
    let tracker = watcher.commit_tracker();
    let notify = tracker.notify();
    let page_bytes = watcher.config.page_bytes;
    let batch_window = Duration::from_millis(watcher.config.publish_batch_ms);
    let stall_delay = Duration::from_millis(watcher.config.publish_stall_ms);
    let mut cache = ValueCache::new(watcher.config.prev_kv_cache_bytes);
    let mut turn_pages = 0usize;

    loop {
        let progress_target = *progress_rx.borrow_and_update();

        match tracker.poll_action(page_bytes, progress_target, batch_window, stall_delay) {
            CommitAction::Publish { batches } => {
                match publish_batches(watcher, &mut cache, batches).await {
                    Ok(()) => {
                        turn_pages += 1;
                        if turn_pages >= PUBLISH_TURN_BUDGET {
                            turn_pages = 0;
                            tokio::task::yield_now().await;
                        }
                    }
                    Err(err) if err.is_transient() => {
                        turn_pages = 0;
                        tracing::warn!("publisher hydrate failed, retrying: {err}");
                        tokio::time::sleep(util::BG_RETRY_BACKOFF).await;
                    }
                    Err(err) => return Err(err),
                }
            }
            CommitAction::Recover { reason, from_head } => {
                turn_pages = 0;
                record_watch_barrier(reason);
                recover_dirty(watcher, &mut cache, from_head).await?;
            }
            CommitAction::AdvanceProgress { target } => {
                turn_pages = 0;
                watcher.publish(ChangePage {
                    events: Vec::new(),
                    revision: target,
                    compact_revision: watcher.mvcc.cached_compact_revision(),
                    has_prev_kv: true,
                });
                tracker.advance_head(target, true);
            }
            CommitAction::WaitUntil(deadline) => {
                turn_pages = 0;
                tokio::select! {
                    biased;
                    _ = progress_rx.changed() => {}
                    _ = notify.notified() => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
            CommitAction::Wait => {
                turn_pages = 0;
                tokio::select! {
                    biased;
                    _ = progress_rx.changed() => {}
                    _ = notify.notified() => {}
                }
            }
        }
    }
}

async fn hydrate_commit_batches(
    watcher: &Watcher,
    cache: &mut ValueCache,
    batches: &mut [CommitBatch],
    need_prev_kv: bool,
) -> Result<i64, Error> {
    let mut slice_latest: HashMap<Bytes, (i64, Option<KeyValue>)> = HashMap::new();
    let mut missing_locs: Vec<(usize, usize)> = Vec::new();
    let mut missing_refs: Vec<PrevValueRef> = Vec::new();

    for (batch_idx, batch) in batches.iter_mut().enumerate() {
        let rev = batch.revision;
        for (ev_idx, pending) in batch.events.iter_mut().enumerate() {
            let event = &mut pending.event;
            if need_prev_kv && let Some(prev_ref) = &pending.prev {
                if let Some((cached_rev, cached_val)) = slice_latest.get(&prev_ref.key)
                    && *cached_rev == prev_ref.value_revision
                {
                    record_watch_cache_lookup(true);
                    event.prev_kv = cached_val.clone();
                } else if let Some(kv) = cache.get(&prev_ref.key, prev_ref.value_revision) {
                    record_watch_cache_lookup(true);
                    event.prev_kv = Some(kv);
                } else {
                    record_watch_cache_lookup(false);
                    missing_locs.push((batch_idx, ev_idx));
                    missing_refs.push(prev_ref.clone());
                }
            }
            let next_val = (event.kind == EventType::Put).then(|| event.kv.clone());
            slice_latest.insert(event.kv.key.clone(), (rev, next_val));
        }
    }

    let compact = if !missing_refs.is_empty() {
        let (compact, resolved) = watcher.mvcc.resolve_watch_values(&missing_refs).await?;
        for ((batch_idx, ev_idx), prev_kv) in missing_locs.into_iter().zip(resolved) {
            batches[batch_idx].events[ev_idx].event.prev_kv = prev_kv;
        }
        compact
    } else {
        watcher.mvcc.cached_compact_revision()
    };

    for batch in batches.iter() {
        cache_apply(cache, batch.events.iter().map(|pending| &pending.event));
    }
    Ok(compact)
}

fn cache_apply<'a>(cache: &mut ValueCache, events: impl Iterator<Item = &'a Event>) {
    for event in events {
        match event.kind {
            EventType::Put => {
                cache.insert(
                    event.kv.key.clone(),
                    event.kv.mod_revision,
                    event.kv.clone(),
                );
            }
            EventType::Delete => cache.remove(&event.kv.key),
        }
    }
}

async fn publish_batches(
    watcher: &Watcher,
    cache: &mut ValueCache,
    mut batches: Vec<CommitBatch>,
) -> Result<(), Error> {
    let need_prev_kv = watcher.needs_prev_kv();
    let compact = match hydrate_commit_batches(watcher, cache, &mut batches, need_prev_kv).await {
        Ok(compact) => compact,
        Err(err) => {
            if err.is_transient() {
                watcher
                    .commit_tracker()
                    .abort_drain(DirtyReason::HydrateFailed);
            }
            return Err(err);
        }
    };

    let min_rev = batches.first().map_or(0, |b| b.revision);
    let max_rev = batches.last().map_or(0, |b| b.revision);

    if min_rev < compact {
        watcher.publish(ChangePage {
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
            .map(|pending| event_bytes(&pending.event))
            .sum();
        if !chunk_events.is_empty() && chunk_bytes + batch_size > page_bytes {
            watcher.publish(ChangePage {
                events: std::mem::take(&mut chunk_events),
                revision: chunk_rev,
                compact_revision: compact,
                has_prev_kv: need_prev_kv,
            });
            chunk_bytes = 0;
        }
        chunk_bytes += batch_size;
        chunk_rev = batch_rev;
        chunk_events.extend(batch.events.into_iter().map(|pending| pending.event));
    }
    if !chunk_events.is_empty() {
        watcher.publish(ChangePage {
            events: chunk_events,
            revision: chunk_rev,
            compact_revision: compact,
            has_prev_kv: need_prev_kv,
        });
    }

    let published_rev = max_rev.max(compact - 1);
    watcher.commit_tracker().finish_drain(published_rev);
    Ok(())
}

async fn recover_dirty(
    watcher: &Watcher,
    cache: &mut ValueCache,
    from_head: i64,
) -> Result<(), Error> {
    let target_v = loop {
        match watcher.mvcc.conflict_barrier_revision().await {
            Ok(target_v) => break target_v,
            Err(err) if err.is_transient() => {
                tracing::warn!("publisher barrier failed, retrying: {err}");
                tokio::time::sleep(util::BG_RETRY_BACKOFF).await;
            }
            Err(err) => return Err(err),
        }
    };
    let mut cursor = from_head + 1;
    let mut swept_to = from_head;
    while cursor <= target_v {
        let need_prev_kv = watcher.needs_prev_kv();
        let page = match watcher
            .mvcc
            .change_page(cursor, target_v, None, need_prev_kv, watcher.page_limit())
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
        cache_apply(cache, page.events.iter());
        watcher.publish(page);
        watcher.commit_tracker().advance_head(swept, false);
        swept_to = swept;
        cursor = swept + 1;
    }
    watcher.commit_tracker().finish_recovery(swept_to, target_v);
    Ok(())
}
