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
    let mut progress_target = watcher.subscribe_progress_target();
    let mut ticks = tokio::time::interval(watcher.poll_interval());
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let (target, from_committed) = tokio::select! {
            changed = committed.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                (*committed.borrow_and_update(), true)
            }
            changed = progress_target.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                (*progress_target.borrow_and_update(), false)
            }
            _ = ticks.tick() => (watcher.mvcc.current_revision().await?, false),
        };
        while next <= target {
            let page = watcher
                .mvcc
                .change_page(
                    next,
                    target,
                    None,
                    watcher.needs_prev_kv(),
                    watcher.page_limit(),
                )
                .await?;
            if page.revision < next {
                break;
            }
            next = page.revision + 1;
            watcher.publish(page);
        }
        if from_committed {
            ticks.reset();
        }
        watcher.record_snapshot();
    }
}
