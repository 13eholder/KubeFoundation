mod change;
mod compact;
mod counter;
mod kv;
mod lease;
mod page_cache;
mod range;
mod status;
mod value;
mod write;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

pub(crate) use lease::{ExpiredLease, ExpiredLeases, RevokeStep};
use page_cache::PageCountCache;
pub(crate) use status::StorageStatus;

use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::commit::CommitStatus;
use crate::config::MvccConfig;
use crate::election::LeaderFence;
use crate::fdb::{ReadOutcome, Tx, TxBudget, run_at};
use crate::layout::{Layout, Meta, decode_i64};
use crate::metrics::TxOp;

const BG_SCAN_CONCURRENCY: usize = 8;

pub(crate) struct Mvcc {
    fence: Arc<LeaderFence>,
    cluster: ClusterDb,
    config: MvccConfig,
    commit_status: Arc<CommitStatus>,
    compact_rev: AtomicI64,
    page_counts: Mutex<PageCountCache>,
}

impl Mvcc {
    pub(crate) async fn read_head(cluster: &ClusterDb) -> Result<(i64, i64), Error> {
        let mut reader = cluster.db.read_tx(TxOp::WatchHead, TxBudget::SinglePoint)?;
        loop {
            let res = run_at(reader.deadline(), async {
                let tx = reader.tx();
                futures::try_join!(
                    async { tx.get_read_version().await.map_err(Error::from) },
                    read_meta(tx, &cluster.layout, Meta::CompactRevision, true),
                )
            })
            .await;
            if let ReadOutcome::Done((rv, compact)) = reader.step(res).await? {
                return Ok((cluster.codec.max_revision(rv), compact));
            }
        }
    }

    pub(crate) fn open_leader(
        cluster: ClusterDb,
        fence: Arc<LeaderFence>,
        config: MvccConfig,
        commit_status: Arc<CommitStatus>,
        compact: i64,
    ) -> Self {
        Self {
            fence,
            cluster,
            config,
            commit_status,
            compact_rev: AtomicI64::new(compact),
            page_counts: Mutex::new(PageCountCache::new()),
        }
    }

    pub(crate) fn cached_compact_revision(&self) -> i64 {
        self.compact_rev.load(Ordering::Acquire)
    }

    pub(super) fn advance_compact_revision(&self, revision: i64) {
        self.compact_rev.fetch_max(revision, Ordering::AcqRel);
    }

    pub(super) async fn refresh_compact_revision(
        &self,
        tx: &Tx,
        snapshot: bool,
    ) -> Result<i64, Error> {
        let compact = read_meta(tx, &self.cluster.layout, Meta::CompactRevision, snapshot).await?;
        self.advance_compact_revision(compact);
        Ok(compact)
    }

    pub(crate) async fn fence_leader(&self, tx: &Tx) -> Result<(), Error> {
        self.fence.check(tx, &self.cluster.layout).await
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(crate) fn commit_status(&self) -> &Arc<CommitStatus> {
        &self.commit_status
    }
}

async fn read_meta(tx: &Tx, layout: &Layout, name: Meta, snapshot: bool) -> Result<i64, Error> {
    let key = name.name().as_bytes();
    let raw = tx
        .get(&layout.pack_meta_key(name), snapshot)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), key))?;
    decode_i64(&raw, key)
}

#[cfg(test)]
#[path = "../tests/unit/range.rs"]
mod range_tests;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;
