use std::sync::Arc;

use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};

use crate::Error;
use crate::metrics::record_req_receipt_inflight;
use crate::store::{Store, now_ms};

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
        let (grant_inflight, cas_inflight) = store.req_inflight();
        record_req_receipt_inflight("grant", grant_inflight);
        record_req_receipt_inflight("cas", cas_inflight);
        let safes = store.req_safe_seqs();
        if last_cleared != Some(safes) {
            store.clear_req_receipts(safes.0, safes.1).await?;
            last_cleared = Some(safes);
        }
        let cutoff = now_ms();
        let page = store.expired_leases(cursor.as_deref(), cutoff).await?;
        for (expire_at_ms, commit) in page.leases {
            store.reap_lease(expire_at_ms, commit, cutoff).await?;
        }
        cursor = page.next;
    }
}
