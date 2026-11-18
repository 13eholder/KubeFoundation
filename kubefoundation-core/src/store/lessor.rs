use std::sync::Arc;

use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};

use super::{Store, now_ms};
use crate::Error;
use crate::metrics::record_req_receipt_inflight;

pub(crate) async fn run(store: Arc<Store>, mut stop: watch::Receiver<bool>) -> Result<(), Error> {
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = reap_loop(&store) => result,
    }
}

async fn reap_loop(store: &Store) -> Result<(), Error> {
    let mut last_cleared = None;
    let mut ticks = interval(store.reap_interval());
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cursor = None;
    loop {
        ticks.tick().await;
        reap_receipts(store, &mut last_cleared).await?;
        let cutoff = now_ms();
        let page = store.expired_leases(cursor.as_deref(), cutoff).await?;
        for (expire_at_ms, commit) in page.leases {
            store.reap_lease(expire_at_ms, commit, cutoff).await?;
        }
        cursor = page.next;
    }
}

async fn reap_receipts(store: &Store, last_cleared: &mut Option<u64>) -> Result<(), Error> {
    record_req_receipt_inflight(store.req_inflight());
    let safe = store.req_safe_seq();
    if *last_cleared != Some(safe) {
        store.clear_req_receipts(safe).await?;
        *last_cleared = Some(safe);
    }
    Ok(())
}
