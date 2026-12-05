use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream};
use tokio::sync::{Mutex, Notify, watch};
use tokio::time::{Interval, MissedTickBehavior};

use crate::config::CompactorConfig;
use crate::metrics::record_compact_revisions;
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

fn new_pacer(max_batches_per_sec: u32) -> Mutex<Interval> {
    assert!(
        max_batches_per_sec > 0,
        "compactor.max_batches_per_sec must be positive"
    );
    let period = (Duration::from_secs(1) / max_batches_per_sec).max(Duration::from_nanos(1));
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    Mutex::new(interval)
}

async fn compact_loop(compactor: &Compactor) -> Result<(), Error> {
    let interval = Duration::from_millis(compactor.config.interval_ms);
    let concurrency = compactor.config.concurrency;
    let pacer = new_pacer(compactor.config.max_batches_per_sec);
    let mut last_reclaimed = 0;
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
            match reclaim_compacted(&compactor.mvcc, target_compact, concurrency, &pacer).await {
                Ok(()) => {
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
    pacer: &Mutex<Interval>,
) -> Result<(), Error> {
    if compact <= 0 {
        return Ok(());
    }
    stream::iter(0..mvcc.change_buckets() as i64)
        .map(|bucket| reclaim_bucket(mvcc, bucket, compact, pacer))
        .buffer_unordered(concurrency)
        .try_collect::<()>()
        .await
}

async fn reclaim_bucket(
    mvcc: &Mvcc,
    bucket: i64,
    compact: i64,
    pacer: &Mutex<Interval>,
) -> Result<(), Error> {
    let mut cursor = None;
    loop {
        match mvcc
            .reclaim_step(bucket, cursor.as_deref(), compact)
            .await?
        {
            ReclaimStep::Empty => break,
            ReclaimStep::Done => {
                pacer.lock().await.tick().await;
                break;
            }
            ReclaimStep::More(next) => {
                pacer.lock().await.tick().await;
                cursor = Some(next);
            }
        }
    }
    Ok(())
}
