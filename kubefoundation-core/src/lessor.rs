use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};

use crate::Error;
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
    let mut ticks = interval(Duration::from_millis(500));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cursor = None;
    loop {
        ticks.tick().await;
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
