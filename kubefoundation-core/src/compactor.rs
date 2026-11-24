use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream};
use tokio::sync::{Notify, watch};

use crate::Error;
use crate::config::CompactorConfig;
use crate::metrics::record_compact_revisions;
use crate::mvcc::Mvcc;

#[derive(Clone)]
pub(crate) struct CompactorWake(Arc<Notify>);

impl CompactorWake {
    pub(crate) fn notify(&self) {
        self.0.notify_one();
    }
}

pub(crate) fn wake_channel() -> CompactorWake {
    CompactorWake(Arc::new(Notify::new()))
}

pub(crate) async fn run(
    mvcc: Arc<Mvcc>,
    wake: CompactorWake,
    config: CompactorConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    if *stop.borrow() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = compact_loop(&mvcc, &wake, Duration::from_millis(config.interval_ms), config.concurrency) => result,
    }
}

async fn compact_loop(
    mvcc: &Mvcc,
    wake: &CompactorWake,
    interval: Duration,
    concurrency: usize,
) -> Result<(), Error> {
    let mut last_reclaimed = 0;
    loop {
        let compact = mvcc.compact_revision().await?;
        record_compact_revisions(compact, last_reclaimed);
        if compact > last_reclaimed {
            reclaim_compacted(mvcc, compact, concurrency).await?;
            last_reclaimed = compact;
            record_compact_revisions(compact, last_reclaimed);
            continue;
        }
        tokio::select! {
            _ = wake.0.notified() => {}
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

async fn reclaim_compacted(mvcc: &Mvcc, compact: i64, concurrency: usize) -> Result<(), Error> {
    if compact <= 0 {
        return Ok(());
    }
    stream::iter(0..mvcc.change_buckets() as i64)
        .map(|bucket| reclaim_bucket(mvcc, bucket, compact))
        .buffer_unordered(concurrency)
        .try_collect::<()>()
        .await
}

async fn reclaim_bucket(mvcc: &Mvcc, bucket: i64, compact: i64) -> Result<(), Error> {
    let mut cursor = None;
    while let Some(next) = mvcc
        .reclaim_step(bucket, cursor.as_deref(), compact)
        .await?
    {
        cursor = Some(next);
    }
    Ok(())
}
