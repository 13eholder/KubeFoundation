mod reaper;
mod table;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) use reaper::{run_reaper, run_reconcile};
use table::{LeaseId, LeaseTable, Phase};
use tokio::sync::Notify;

use crate::Error;
use crate::config::LeaseConfig;
use crate::metrics::record_lessor_reap;
use crate::mvcc::{Mvcc, RevokeStep, now_ms};

const MIN_LEASE_TTL_SECS: i64 = 5;
const MAX_LEASE_TTL_SECS: i64 = 9_000_000_000;
const MIN_RECENTLY_DELETED_TTL_MS: i64 = 60_000;

pub(crate) struct Lessor {
    mvcc: Arc<Mvcc>,
    table: Mutex<LeaseTable>,
    wake: Notify,
    config: LeaseConfig,
}

impl Lessor {
    pub(crate) async fn recover(mvcc: Arc<Mvcc>, config: LeaseConfig) -> Result<Arc<Self>, Error> {
        let mut table = LeaseTable::new();
        let mut cursor = None;
        loop {
            let page = mvcc.load_leases(cursor.as_deref()).await?;
            for (id, record) in page.leases {
                if record.revoking {
                    table.insert_revoking(id);
                } else {
                    table.insert_active(id, record.expire_at_ms);
                }
            }
            if page.next.is_none() {
                break;
            }
            cursor = page.next;
        }
        Ok(Arc::new(Self {
            mvcc,
            table: Mutex::new(table),
            wake: Notify::new(),
            config,
        }))
    }

    pub(crate) async fn grant(&self, ttl: i64) -> Result<(i64, i64), Error> {
        if ttl > MAX_LEASE_TTL_SECS {
            return Err(Error::LeaseTtlTooLarge);
        }
        let ttl = ttl.max(MIN_LEASE_TTL_SECS);
        let ttl_ms = ttl.checked_mul(1000).ok_or(Error::LeaseTtlTooLarge)?;
        let expire_at_ms = now_ms()
            .checked_add(ttl_ms)
            .ok_or(Error::LeaseTtlTooLarge)?;
        let id = self.mvcc.put_lease(ttl, expire_at_ms).await?;
        let min_deleted_at = now_ms() - self.recently_deleted_ttl_ms();
        {
            let mut table = self.table.lock().expect("lease table mutex poisoned");
            table.trim_recently_deleted(min_deleted_at);
            table.insert_active(id, expire_at_ms);
        }
        self.wake.notify_one();
        Ok((id, ttl))
    }

    pub(crate) async fn reconcile(&self) -> Result<(), Error> {
        let retention = self.recently_deleted_ttl_ms();
        let now = now_ms();
        let snapshot_gen = {
            let mut table = self.table.lock().expect("lease table mutex poisoned");
            table.trim_recently_deleted(now - retention);
            table.next_gen
        };

        let mut fdb_leases = HashMap::new();
        let mut cursor = None;
        loop {
            let page = self.mvcc.load_leases(cursor.as_deref()).await?;
            for (id, record) in page.leases {
                fdb_leases.insert(id, record);
            }
            if page.next.is_none() {
                break;
            }
            cursor = page.next;
        }

        let mut adopted = false;
        {
            let mut table = self.table.lock().expect("lease table mutex poisoned");
            for (&id, state) in &table.leases {
                if state.phase == Phase::Active
                    && state.generation <= snapshot_gen
                    && !fdb_leases.contains_key(&id)
                {
                    return Err(Error::data_loss(
                        "active lease missing from storage",
                        &id.to_le_bytes(),
                    ));
                }
            }
            for (id, record) in fdb_leases {
                if record.revoking {
                    if table.promote_revoking(id) || table.insert_revoking(id) {
                        adopted = true;
                    }
                } else if table.insert_active(id, record.expire_at_ms) {
                    adopted = true;
                }
            }
        }
        if adopted {
            self.wake.notify_one();
        }
        Ok(())
    }

    fn take_expired(&self, now_ms: i64) -> Vec<LeaseId> {
        self.table
            .lock()
            .expect("lease table mutex poisoned")
            .take_expired(now_ms)
    }

    fn next_expiry(&self) -> Option<i64> {
        self.table
            .lock()
            .expect("lease table mutex poisoned")
            .expiry
            .first()
            .map(|&(exp, _)| exp)
    }

    async fn revoke_lease(&self, id: LeaseId) -> Result<(), Error> {
        if let Err(err) = self.mvcc.mark_lease_revoking(id).await {
            record_lessor_reap("error");
            return Err(err);
        }
        loop {
            match self.mvcc.revoke_page(id, self.config.revoke_batch).await {
                Ok(RevokeStep::Continue) => {}
                Ok(RevokeStep::Done) => break,
                Err(err) => {
                    record_lessor_reap("error");
                    return Err(err);
                }
            }
        }
        if let Err(err) = self.mvcc.delete_lease(id).await {
            record_lessor_reap("error");
            return Err(err);
        }
        record_lessor_reap("ok");
        let now = now_ms();
        let min_deleted_at = now - self.recently_deleted_ttl_ms();
        self.table
            .lock()
            .expect("lease table mutex poisoned")
            .record_deleted(id, now, min_deleted_at);
        Ok(())
    }

    fn reconcile_interval(&self) -> Duration {
        Duration::from_millis(self.config.reconcile_interval_ms)
    }

    fn recently_deleted_ttl_ms(&self) -> i64 {
        (self.config.reconcile_interval_ms as i64)
            .saturating_mul(2)
            .max(MIN_RECENTLY_DELETED_TTL_MS)
    }
}
