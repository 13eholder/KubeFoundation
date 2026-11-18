use std::sync::Arc;

use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};

use super::receipt::ReceiptGc;
use super::{Store, now_ms};
use crate::Error;

pub(crate) async fn run(store: Arc<Store>, mut stop: watch::Receiver<bool>) -> Result<(), Error> {
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = reap_loop(&store) => result,
    }
}

async fn reap_loop(store: &Store) -> Result<(), Error> {
    let mut receipts = ReceiptGc::new();
    let mut ticks = interval(store.reap_interval());
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cursor = None;
    loop {
        ticks.tick().await;
        receipts.step(store).await?;
        let cutoff = now_ms();
        let page = store.scan_expired_leases(cursor.as_deref(), cutoff).await?;
        for (expire_at_ms, commit) in page.leases {
            store.reap_lease(expire_at_ms, commit, cutoff).await?;
        }
        cursor = page.next;
    }
}
