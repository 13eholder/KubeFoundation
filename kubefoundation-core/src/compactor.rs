// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Logical compaction advancement and paced concurrent physical reclamation scheduler.

use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream};
use tokio::sync::{Mutex, Notify, watch};
use tokio::time::{Instant, Interval, MissedTickBehavior};

use crate::config::CompactorConfig;
use crate::metrics::{record_compact_revisions, record_compactor_pacer_bypass};
use crate::mvcc::{Mvcc, ReclaimStep};
use crate::{Error, util};

pub(crate) struct Compactor {
    mvcc: Arc<Mvcc>,
    wake: Notify,
    reclaimed: watch::Sender<i64>,
    stop: watch::Receiver<bool>,
    config: CompactorConfig,
}

impl Compactor {
    pub(crate) fn new(
        mvcc: Arc<Mvcc>,
        stop: watch::Receiver<bool>,
        config: CompactorConfig,
    ) -> Self {
        Self {
            mvcc,
            wake: Notify::new(),
            reclaimed: watch::channel(0).0,
            stop,
            config,
        }
    }

    /// Advances persistent `CompactRevision`, optionally blocking until physical reclamation catches up.
    pub(crate) async fn compact(&self, revision: i64, physical: bool) -> Result<i64, Error> {
        let rev = self.mvcc.compact(revision).await?;
        if physical {
            let mut rx = self.reclaimed.subscribe();
            let mut stop = self.stop.clone();
            self.wake.notify_one();
            while *rx.borrow_and_update() < revision {
                tokio::select! {
                    biased;
                    _ = util::wait_flag(&mut stop) => return Err(Error::LeadershipLost),
                    res = rx.changed() => {
                        if res.is_err() {
                            return Err(Error::LeadershipLost);
                        }
                    }
                }
            }
        }
        Ok(rev)
    }
}

pub(crate) async fn run_compactor(
    compactor: Arc<Compactor>,
    stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    util::run_until_stop(stop, compact_loop(&compactor)).await
}

struct RowPacer {
    batch_rows: usize,
    state: Mutex<(usize, Interval)>,
}

impl RowPacer {
    fn new(batch_rows: usize, max_batches_per_sec: u32) -> Self {
        assert!(
            max_batches_per_sec > 0,
            "compactor.max_batches_per_sec must be positive"
        );
        let period = (Duration::from_secs(1) / max_batches_per_sec).max(Duration::from_nanos(1));
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self {
            batch_rows: batch_rows.max(1),
            state: Mutex::new((0, interval)),
        }
    }

    async fn pace(&self, reclaimed_rows: usize, bypass: bool) {
        if bypass || reclaimed_rows == 0 {
            return;
        }
        let mut guard = self.state.lock().await;
        let (carry, interval) = &mut *guard;
        let total = carry.saturating_add(reclaimed_rows);
        let ticks = total / self.batch_rows;
        *carry = total % self.batch_rows;
        for _ in 0..ticks {
            interval.tick().await;
        }
    }
}

async fn compact_loop(compactor: &Compactor) -> Result<(), Error> {
    let interval = Duration::from_millis(compactor.config.interval_ms);
    let lag_threshold = interval / 2;
    let concurrency = compactor.config.concurrency;
    let pacer = RowPacer::new(Mvcc::COMPACT_BATCH, compactor.config.max_batches_per_sec);
    let mut last_reclaimed = 0;
    let mut bypass_pacer = false;
    record_compactor_pacer_bypass(bypass_pacer);
    loop {
        let notified = compactor.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let target_compact = match compactor.mvcc.compact_revision().await {
            Ok(compact) => compact,
            Err(err) if err.is_transient() => {
                tracing::warn!("compactor read compact revision failed, retrying: {err}");
                tokio::time::sleep(util::BG_RETRY_BACKOFF).await;
                continue;
            }
            Err(err) => return Err(err),
        };
        record_compact_revisions(target_compact, last_reclaimed);
        if target_compact > last_reclaimed {
            let started = Instant::now();
            match reclaim_compacted(
                &compactor.mvcc,
                target_compact,
                concurrency,
                &pacer,
                bypass_pacer,
            )
            .await
            {
                Ok(()) => {
                    // Bypass pacing on the next cycle if reclamation took over half of `interval_ms`.
                    bypass_pacer = !lag_threshold.is_zero() && started.elapsed() > lag_threshold;
                    record_compactor_pacer_bypass(bypass_pacer);
                    last_reclaimed = target_compact;
                    compactor.reclaimed.send_if_modified(|cur| {
                        if target_compact > *cur {
                            *cur = target_compact;
                            true
                        } else {
                            false
                        }
                    });
                    record_compact_revisions(target_compact, last_reclaimed);
                    continue;
                }
                Err(err) if err.is_transient() => {
                    tracing::warn!("compactor reclaim failed, retrying: {err}");
                    tokio::time::sleep(util::BG_RETRY_BACKOFF).await;
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        tokio::select! {
            _ = &mut notified => {}
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

async fn reclaim_compacted(
    mvcc: &Mvcc,
    compact: i64,
    concurrency: usize,
    pacer: &RowPacer,
    bypass_pacer: bool,
) -> Result<(), Error> {
    if compact <= 0 {
        return Ok(());
    }
    let subranges = mvcc.compact_subranges(compact, concurrency > 1).await?;
    stream::iter(subranges)
        .map(|(begin, end)| reclaim_range(mvcc, begin, end, pacer, bypass_pacer))
        .buffer_unordered(concurrency.max(1))
        .try_collect::<()>()
        .await
}

async fn reclaim_range(
    mvcc: &Mvcc,
    mut cursor: Vec<u8>,
    end: Vec<u8>,
    pacer: &RowPacer,
    bypass_pacer: bool,
) -> Result<(), Error> {
    loop {
        match mvcc.reclaim_step(&cursor, &end).await? {
            ReclaimStep::Empty => break,
            ReclaimStep::Done { rows } => {
                pacer.pace(rows, bypass_pacer).await;
                break;
            }
            ReclaimStep::More { rows, next_cursor } => {
                pacer.pace(rows, bypass_pacer).await;
                cursor = next_cursor;
            }
        }
    }
    Ok(())
}
