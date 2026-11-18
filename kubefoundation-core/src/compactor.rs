use std::sync::Arc;

use tokio::sync::watch;

use crate::Error;
use crate::metrics::record_compact_revisions;
use crate::store::Store;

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
    loop {
        let compact = store.compact_revision().await?;
        record_compact_revisions(compact, last_reclaimed);
        if compact > last_reclaimed {
            last_reclaimed = store.reclaim_compacted().await?;
            record_compact_revisions(compact, last_reclaimed);
            continue;
        }
        store.compacted.notified().await;
    }
}
