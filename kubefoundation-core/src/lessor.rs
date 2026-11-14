use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};

use crate::error::Error;
use crate::store::Store;
use crate::store::lease::now_ms;

pub(crate) async fn run(store: Arc<Store>, mut stop: watch::Receiver<bool>) -> Result<(), Error> {
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = reap_loop(&store) => result,
    }
}

async fn reap_loop(store: &Store) -> Result<(), Error> {
    let mut ticks = interval(Duration::from_millis(500));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cursor = None;
    loop {
        ticks.tick().await;
        let cutoff = now_ms();
        let page = store.expired_leases(cursor.as_deref(), cutoff).await?;
        for (expire_at_ms, commit) in page.leases {
            store.reap_lease(expire_at_ms, commit, cutoff).await?;
        }
        cursor = page.next;
    }
}
