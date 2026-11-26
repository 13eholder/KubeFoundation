use std::sync::Arc;

use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use super::Lessor;
use crate::Error;
use crate::util::run_until_stop;

pub(crate) async fn run_reconcile(
    lessor: Arc<Lessor>,
    stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    run_until_stop(stop, reconcile_loop(&lessor)).await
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
