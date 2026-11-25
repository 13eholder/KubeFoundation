mod change;
mod commit_status;
mod compact;
mod counter;
mod kv;
mod lease;
mod range;
mod status;
mod value;
mod write;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

pub(crate) use commit_status::{CommitBatch, CommitStatus, DirtyKind, PublisherAction};
pub(crate) use lease::{RevokeStep, now_ms};
use range::PageCountCache;
pub(crate) use status::StorageStatus;

use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::config::MvccConfig;
use crate::election::LeaderFence;
use crate::fdb::{Tx, TxBudget};
use crate::layout::{Layout, Meta, decode_i64};
use crate::metrics::TxOp;

const BG_SCAN_CONCURRENCY: usize = 8;

pub(crate) struct Mvcc {
    fence: Arc<LeaderFence>,
    cluster: ClusterDb,
    config: MvccConfig,
    revoke_page_bytes: usize,
    commit_status: Arc<CommitStatus>,
    local_committed_max: AtomicI64,
    compact_rev: AtomicI64,
    page_counts: Mutex<PageCountCache>,
}

impl Mvcc {
    #[cfg(all(test, feature = "fdb-tests"))]
    pub(crate) async fn open_leader(
        cluster: ClusterDb,
        fence: Arc<LeaderFence>,
        config: MvccConfig,
    ) -> Result<Self, Error> {
        let watch = crate::config::WatchConfig::default();
        let (mvcc, _) = Self::open_leader_with_commit_status(
            cluster,
            fence,
            config,
            watch.page_bytes,
            watch.publish_buffer_bytes,
        )
        .await?;
        Ok(mvcc)
    }

    pub(crate) async fn open_leader_with_commit_status(
        cluster: ClusterDb,
        fence: Arc<LeaderFence>,
        config: MvccConfig,
        revoke_page_bytes: usize,
        publish_buffer_bytes: usize,
    ) -> Result<(Self, i64), Error> {
        let (rv, compact) = cluster
            .db
            .read(TxOp::Compact, TxBudget::SinglePoint, |tx| {
                let layout = &cluster.layout;
                async move {
                    futures::try_join!(
                        async { tx.get_read_version().await.map_err(Error::from) },
                        read_meta(&tx, layout, Meta::CompactRevision, true),
                    )
                }
            })
            .await?;
        let head = cluster.codec.max_revision(rv);
        let mvcc = Self {
            fence,
            cluster,
            config,
            revoke_page_bytes,
            commit_status: Arc::new(CommitStatus::new(head, publish_buffer_bytes)),
            local_committed_max: AtomicI64::new(head),
            compact_rev: AtomicI64::new(compact),
            page_counts: Mutex::new(PageCountCache::new()),
        };
        Ok((mvcc, head))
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

    pub(crate) fn commit_status(&self) -> &Arc<CommitStatus> {
        &self.commit_status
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
