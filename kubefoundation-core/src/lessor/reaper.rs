use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use super::Lessor;
use crate::Error;
use crate::util::{now_ms, run_until_stop};

pub(crate) async fn run_reaper(
    lessor: Arc<Lessor>,
    stop: watch::Receiver<bool>,
) -> Result<(), Error> {
    run_until_stop(stop, reap_loop(&lessor)).await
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
