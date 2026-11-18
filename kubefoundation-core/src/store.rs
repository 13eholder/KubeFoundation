mod compact;
mod lease;
mod range;
mod receipt;
mod retry;
mod seq;
mod txn;
mod watch;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

use std::time::Duration;

pub(crate) use lease::now_ms;
pub use range::fast_path_counter;
use range::read_value;
use receipt::{CommitState, PendingCommit, ReceiptOutcome};
use retry::{retry_commit, retry_recovery, retry_write};
use seq::SeqTracker;
use tokio::sync::{Notify, watch as sync_watch};
pub(crate) use watch::{WatchPage, matches_key};

use crate::Error;
use crate::config::{ElectionConfig, StoreConfig, WatchConfig};
use crate::election::{self, Leadership};
use crate::fdb::{Fdb, Tx};
use crate::layout::{LEADER_STATE_ACTIVE, Layout, LeaderEpochRecord, Meta, decode_i64};
use crate::metrics::{TxOp, record_storage_status};
use crate::rev::RevisionCodec;

pub(crate) struct Store {
    cluster_id: u64,
    epoch: u64,
    owner: [u8; 16],
    db: Fdb,
    layout: Layout,
    codec: RevisionCodec,
    config: StoreConfig,
    watch: WatchConfig,
    pub(crate) changes: Notify,
    pub(crate) compacted: Notify,
    grant_seq: SeqTracker,
    cas_seq: SeqTracker,
    leadership_lost: sync_watch::Sender<bool>,
}

impl Store {
    pub(crate) fn open_leader(
        db: Fdb,
        cluster_id: u64,
        base: i64,
        leadership: &Leadership,
        config: StoreConfig,
        watch: WatchConfig,
    ) -> Self {
        Self {
            cluster_id,
            epoch: leadership.epoch,
            owner: leadership.owner,
            db,
            layout: Layout::new(cluster_id),
            codec: RevisionCodec::new(base),
            config,
            watch,
            changes: Notify::new(),
            compacted: Notify::new(),
            grant_seq: SeqTracker::new(),
            cas_seq: SeqTracker::new(),
            leadership_lost: leadership.lost.clone(),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn bootstrap(db: Fdb, cluster_id: u64) -> Result<Self, Error> {
        let layout = Layout::new(cluster_id);
        let base = election::ensure_cluster_meta(&db, &layout).await?;
        let (_stop_tx, stop_rx) = sync_watch::channel(false);
        let leadership =
            election::campaign_until_leader(&db, &layout, ElectionConfig::default(), stop_rx)
                .await?
                .ok_or_else(|| Error::Internal("election canceled during bootstrap".into()))?;
        Ok(Self::open_leader(
            db,
            cluster_id,
            base,
            &leadership,
            StoreConfig::default(),
            WatchConfig::default(),
        ))
    }

    #[allow(dead_code)]
    pub(crate) async fn step_down(&self) -> Result<(), Error> {
        election::step_down(&self.db, &self.layout, self.epoch, self.owner).await
    }

    pub(crate) async fn fence_leader(&self, tx: &Tx) -> Result<(), Error> {
        let Some(raw) = tx
            .get(&self.layout.pack_meta_key(Meta::LeaderEpoch), false)
            .await?
        else {
            election::mark_leadership_lost(&self.leadership_lost, self.epoch);
            return Err(Error::LeadershipLost);
        };
        let record = LeaderEpochRecord::decode(&raw)?;
        if record.state != LEADER_STATE_ACTIVE
            || record.epoch != self.epoch
            || record.owner != self.owner
        {
            election::mark_leadership_lost(&self.leadership_lost, self.epoch);
            return Err(Error::LeadershipLost);
        }
        Ok(())
    }

    pub(crate) async fn storage_status(&self) -> Result<(i64, i64), Error> {
        let (begin, end) = self.layout.cluster_range();
        let (revision, size) = self
            .db
            .read(TxOp::StorageStatus, |tx| {
                let (begin, end) = (&begin, &end);
                async move {
                    let (rv, size) = futures::try_join!(
                        tx.get_read_version(),
                        tx.get_estimated_range_size_bytes(begin, end),
                    )?;
                    Ok((self.codec.rv_upper(rv), size))
                }
            })
            .await?;
        record_storage_status(revision, size);
        Ok((revision, size))
    }

    pub(crate) fn member_id(&self) -> u64 {
        self.epoch
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    pub(crate) fn reap_interval(&self) -> Duration {
        Duration::from_millis(self.config.reap_interval_ms)
    }

    pub(crate) fn req_safe_seqs(&self) -> (u64, u64) {
        (self.grant_seq.safe_seq(), self.cas_seq.safe_seq())
    }

    pub(crate) fn req_inflight(&self) -> (usize, usize) {
        (self.grant_seq.inflight_len(), self.cas_seq.inflight_len())
    }
}

async fn read_meta(tx: &Tx, layout: &Layout, name: Meta, snapshot: bool) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.pack_meta_key(name), snapshot)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))?;
    decode_i64(&raw)
}
