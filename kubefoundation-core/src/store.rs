mod compact;
mod compactor;
mod lease;
mod lessor;
mod range;
mod receipt;
mod seq;
mod txn;
mod watch;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

use std::sync::Arc;
use std::time::Duration;

pub(crate) use compactor::run as run_compactor;
pub(crate) use lease::now_ms;
pub(crate) use lessor::run as run_lessor;
pub use range::fast_path_counter;
use range::read_value;
use receipt::ReceiptWitness;
use seq::SeqTracker;
use tokio::sync::Notify;
pub(crate) use watch::WatchPage;

use crate::Error;
use crate::config::StoreConfig;
use crate::fdb::{Fdb, Tx};
use crate::fence::LeaderFence;
use crate::layout::{Layout, Meta, decode_i64};
use crate::metrics::{TxOp, record_storage_status};
use crate::rev::RevisionCodec;

pub(crate) struct Store {
    fence: Arc<LeaderFence>,
    db: Fdb,
    layout: Layout,
    codec: RevisionCodec,
    config: StoreConfig,
    changes: Notify,
    compacted: Notify,
    req_seq: SeqTracker,
}

impl Store {
    pub(crate) fn open_leader(
        db: Fdb,
        cluster_id: u64,
        base: i64,
        fence: Arc<LeaderFence>,
        config: StoreConfig,
    ) -> Self {
        Self {
            fence,
            db,
            layout: Layout::new(cluster_id),
            codec: RevisionCodec::new(base),
            config,
            changes: Notify::new(),
            compacted: Notify::new(),
            req_seq: SeqTracker::new(),
        }
    }

    pub(crate) async fn fence_leader(&self, tx: &Tx) -> Result<(), Error> {
        self.fence.check(tx, &self.layout).await
    }

    pub(crate) fn reap_interval(&self) -> Duration {
        Duration::from_millis(self.config.reap_interval_ms)
    }

    pub(crate) fn req_safe_seq(&self) -> u64 {
        self.req_seq.safe_seq()
    }

    pub(crate) fn req_inflight(&self) -> usize {
        self.req_seq.inflight_len()
    }

    pub(crate) fn notify_changes(&self) {
        self.changes.notify_one();
    }

    pub(crate) async fn wait_changes(&self) {
        self.changes.notified().await;
    }
}

pub(crate) async fn storage_status(
    db: &Fdb,
    layout: &Layout,
    codec: &RevisionCodec,
) -> Result<(i64, i64), Error> {
    let (begin, end) = layout.cluster_range();
    let (revision, size) = db
        .read(TxOp::StorageStatus, |tx| {
            let (begin, end) = (&begin, &end);
            async move {
                let (rv, size) = futures::try_join!(
                    tx.get_read_version(),
                    tx.get_estimated_range_size_bytes(begin, end),
                )?;
                Ok((codec.rv_upper(rv), size))
            }
        })
        .await?;
    record_storage_status(revision, size);
    Ok((revision, size))
}

async fn read_meta(tx: &Tx, layout: &Layout, name: Meta, snapshot: bool) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.pack_meta_key(name), snapshot)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))?;
    decode_i64(&raw)
}
