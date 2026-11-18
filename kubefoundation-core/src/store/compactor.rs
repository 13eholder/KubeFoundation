use std::sync::Arc;

use tokio::sync::watch;

use super::Store;
use crate::Error;
use crate::metrics::record_compact_revisions;

pub(crate) async fn run(store: Arc<Store>, mut stop: watch::Receiver<bool>) -> Result<(), Error> {
    if *stop.borrow() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = compact_loop(&store) => result,
    }
}

async fn compact_loop(store: &Store) -> Result<(), Error> {
    let mut last_reclaimed = 0;
    let interval = store.compact_interval();
    loop {
        let compact = store.compact_revision().await?;
        record_compact_revisions(compact, last_reclaimed);
        if compact > last_reclaimed {
            store.reclaim_compacted(compact).await?;
            last_reclaimed = compact;
            record_compact_revisions(compact, last_reclaimed);
            continue;
        }
        tokio::select! {
            _ = store.compacted.notified() => {}
            _ = tokio::time::sleep(interval) => {}
        }
    }
}
