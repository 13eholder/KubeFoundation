mod change;
mod compact;
mod counter;
mod kv;
mod lease;
mod range;
mod receipt;
mod status;
mod value;
mod write;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

pub(crate) use change::{WatchPage, WatchPageLimit};
pub(crate) use lease::{RevokeStep, now_ms};
use range::PageCountCache;
use receipt::SeqTracker;
pub(crate) use status::StorageStatus;
use tokio::sync::watch;

use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::config::MvccConfig;
use crate::election::LeaderFence;
use crate::fdb::Tx;
use crate::layout::{Layout, Meta, decode_i64};
use crate::metrics::TxOp;

pub(crate) struct Mvcc {
    fence: Arc<LeaderFence>,
    cluster: ClusterDb,
    config: MvccConfig,
    committed: watch::Sender<i64>,
    compact_rev: AtomicI64,
    receipt_seq: SeqTracker,
    page_counts: Mutex<PageCountCache>,
}

impl Mvcc {
    pub(crate) async fn open_leader(
        cluster: ClusterDb,
        fence: Arc<LeaderFence>,
        config: MvccConfig,
    ) -> Result<Self, Error> {
        let compact = cluster
            .db
            .read(TxOp::Compact, |tx| {
                let layout = &cluster.layout;
                async move { read_meta(&tx, layout, Meta::CompactRevision, true).await }
            })
            .await?;
        Ok(Self {
            fence,
            cluster,
            config,
            committed: watch::channel(0).0,
            compact_rev: AtomicI64::new(compact),
            receipt_seq: SeqTracker::new(),
            page_counts: Mutex::new(PageCountCache::new()),
        })
    }

    pub(crate) fn cached_compact_revision(&self) -> i64 {
        self.compact_rev.load(Ordering::Acquire)
    }

    pub(super) fn advance_compact_revision(&self, revision: i64) {
        self.compact_rev.fetch_max(revision, Ordering::AcqRel);
    }

    pub(crate) fn status_handle(&self) -> StorageStatus {
        StorageStatus::new(self.cluster.clone())
    }

    pub(crate) async fn fence_leader(&self, tx: &Tx) -> Result<(), Error> {
        self.fence.check(tx, &self.cluster.layout).await
    }

    pub(crate) fn scan_concurrency(&self) -> usize {
        self.config.scan_concurrency
    }

    #[cfg(all(test, feature = "fdb-tests"))]
    pub(crate) fn receipt_safe_seq(&self) -> u64 {
        self.receipt_seq.safe_seq()
    }

    pub(crate) fn subscribe_committed(&self) -> watch::Receiver<i64> {
        self.committed.subscribe()
    }

    pub(super) fn advance_committed(&self, revision: i64) {
        self.committed.send_if_modified(|current| {
            if revision > *current {
                *current = revision;
                true
            } else {
                false
            }
        });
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
