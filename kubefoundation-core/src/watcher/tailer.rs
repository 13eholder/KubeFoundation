use std::sync::Arc;

use tokio::time::MissedTickBehavior;

use super::Watcher;
use crate::Error;

pub(crate) async fn run(watcher: Arc<Watcher>) -> Result<(), Error> {
    let mut stop = watcher.stop.clone();
    if *stop.borrow() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = tail(&watcher) => result,
    }
}

async fn tail(watcher: &Watcher) -> Result<(), Error> {
    let mut next = watcher.head() + 1;
    let mut committed = watcher.mvcc.subscribe_committed();
    let mut ticks = tokio::time::interval(watcher.poll_interval());
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let target = tokio::select! {
            changed = committed.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                *committed.borrow_and_update()
            }
            _ = watcher.wait_progress_poke() => watcher.mvcc.change_head().await?.0,
            _ = ticks.tick() => watcher.mvcc.change_head().await?.0,
        };
        while next <= target {
            let page = watcher
                .mvcc
                .change_page(next, target, None, watcher.page_limit())
                .await?;
            next = page.revision + 1;
            watcher.publish(page);
        }
        watcher.record_snapshot();
    }
}
