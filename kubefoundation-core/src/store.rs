mod compact;
mod compactor;
mod counter;
mod lease;
mod lessor;
mod range;
mod receipt;
mod seq;
mod txn;
mod value;
mod watch;

use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) use compactor::run as run_compactor;
pub(crate) use lease::now_ms;
pub(crate) use lessor::run as run_lessor;
use range::PageCountCache;
use receipt::ReceiptWitness;
use seq::SeqTracker;
use tokio::sync::Notify;
pub(crate) use watch::{WatchPage, WatchPageLimit};

use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::config::StoreConfig;
use crate::fdb::Tx;
use crate::fence::LeaderFence;
use crate::layout::{Layout, Meta, decode_i64};
use crate::metrics::{TxOp, record_storage_status};

#[derive(Clone)]
pub(crate) struct StorageStatus(ClusterDb);

impl StorageStatus {
    pub(crate) fn new(cluster: ClusterDb) -> Self {
        Self(cluster)
    }

    pub(crate) async fn health_check(&self) -> Result<(), Error> {
        self.0.db.health_check().await.map_err(Error::from)
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, Error> {
        self.0.db.main_thread_busyness().await.map_err(Error::from)
    }

    pub(crate) async fn status(&self) -> Result<(i64, i64), Error> {
        let (begin, end) = self.0.layout.cluster_range();
        let codec = self.0.codec;
        let (revision, size) = self
            .0
            .db
            .read(TxOp::StorageStatus, |tx| {
                let (begin, end) = (&begin, &end);
                async move {
                    let (rv, size) = futures::try_join!(
                        tx.get_read_version(),
                        tx.get_estimated_range_size_bytes(begin, end),
                    )?;
                    Ok((codec.max_revision(rv), size))
                }
            })
            .await?;
        record_storage_status(revision, size);
        Ok((revision, size))
    }
}

pub(crate) struct Store {
    fence: Arc<LeaderFence>,
    cluster: ClusterDb,
    config: StoreConfig,
    changes: Notify,
    compacted: Notify,
    receipt_seq: SeqTracker,
    page_counts: Mutex<PageCountCache>,
}

impl Store {
    pub(crate) fn open_leader(
        cluster: ClusterDb,
        fence: Arc<LeaderFence>,
        config: StoreConfig,
    ) -> Self {
        Self {
            fence,
            cluster,
            config,
            changes: Notify::new(),
            compacted: Notify::new(),
            receipt_seq: SeqTracker::new(),
            page_counts: Mutex::new(PageCountCache::new()),
        }
    }

    pub(crate) fn status_handle(&self) -> StorageStatus {
        StorageStatus(self.cluster.clone())
    }

    pub(crate) async fn fence_leader(&self, tx: &Tx) -> Result<(), Error> {
        self.fence.check(tx, &self.cluster.layout).await
    }

    pub(crate) fn compact_interval(&self) -> Duration {
        Duration::from_millis(self.config.compact_interval_ms)
    }

    pub(crate) fn reap_interval(&self) -> Duration {
        Duration::from_millis(self.config.reap_interval_ms)
    }

    pub(crate) fn receipt_safe_seq(&self) -> u64 {
        self.receipt_seq.safe_seq()
    }

    pub(crate) fn receipt_inflight(&self) -> usize {
        self.receipt_seq.inflight_len()
    }

    pub(crate) fn notify_changes(&self) {
        self.changes.notify_one();
    }

    pub(crate) async fn wait_changes(&self) {
        self.changes.notified().await;
    }
}

async fn read_meta(tx: &Tx, layout: &Layout, name: Meta, snapshot: bool) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.pack_meta_key(name), snapshot)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))?;
    decode_i64(&raw)
}

#[cfg(test)]
#[path = "../tests/unit/range.rs"]
mod range_tests;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;
