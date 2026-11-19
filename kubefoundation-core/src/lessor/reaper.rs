use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use super::Lessor;
use crate::Error;
use crate::mvcc::now_ms;

pub(crate) async fn run_reaper(
    lessor: Arc<Lessor>,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    if *stop.borrow() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = reap_loop(&lessor) => result,
    }
}

async fn reap_loop(lessor: &Lessor) -> Result<(), Error> {
    loop {
        let expired = lessor.take_expired(now_ms());
        if !expired.is_empty() {
            for id in expired {
                lessor.revoke_lease(id).await?;
            }
            continue;
        }
        let notified = lessor.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match lessor.next_expiry() {
            Some(deadline) => {
                let now = now_ms();
                if deadline <= now {
                    continue;
                }
                let wait = Duration::from_millis((deadline - now) as u64);
                tokio::select! {
                    _ = &mut notified => {}
                    _ = tokio::time::sleep(wait) => {}
                }
            }
            None => notified.await,
        }
    }
}

pub(crate) async fn run_reconcile(
    lessor: Arc<Lessor>,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    if *stop.borrow() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = stop.changed() => Ok(()),
        result = reconcile_loop(&lessor) => result,
    }
}

async fn reconcile_loop(lessor: &Lessor) -> Result<(), Error> {
    let period = lessor.reconcile_interval();
    let mut ticks = interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        lessor.reconcile().await?;
    }
}
