mod compact;
mod lease;
mod range;
mod txn;
mod watch;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

pub(crate) use lease::now_ms;
pub use range::fast_path_counter;
use range::read_value;
use tokio::sync::{Notify, watch as sync_watch};
pub(crate) use watch::{WatchPage, matches_key};

use crate::Error;
use crate::config::{ElectionConfig, StoreConfig, WatchConfig};
use crate::election::{self, Leadership};
use crate::fdb::{Fdb, MutationType, Tx, TxCommitError, TxCommitted};
use crate::layout::{
    LEADER_STATE_ACTIVE, Layout, LeaderEpochRecord, Meta, REQUEST_KIND_CAS, REQUEST_KIND_GRANT,
    REQUEST_RECEIPT_LEN, decode_i64,
};
use crate::metrics::{
    RecoveryKind, RecoveryOutcome, RetryReason, TxOp, record_commit_recovery, record_storage_status,
};
use crate::rev::{CommitVersion, RevisionCodec};

struct SeqState {
    next_seq: u64,
    inflight: BTreeSet<u64>,
}

pub(crate) struct SeqTracker {
    state: Mutex<SeqState>,
}

impl SeqTracker {
    fn new() -> Self {
        Self {
            state: Mutex::new(SeqState {
                next_seq: 0,
                inflight: BTreeSet::new(),
            }),
        }
    }

    pub(crate) fn acquire(&self) -> SeqGuard<'_> {
        let mut state = self.state.lock().expect("seq tracker mutex poisoned");
        let seq = state.next_seq;
        state.next_seq += 1;
        state.inflight.insert(seq);
        SeqGuard { tracker: self, seq }
    }

    pub(crate) fn safe_seq(&self) -> u64 {
        let state = self.state.lock().expect("seq tracker mutex poisoned");
        state.inflight.first().copied().unwrap_or(state.next_seq)
    }

    pub(crate) fn inflight_len(&self) -> usize {
        self.state
            .lock()
            .expect("seq tracker mutex poisoned")
            .inflight
            .len()
    }

    fn release(&self, seq: u64) {
        let mut state = self.state.lock().expect("seq tracker mutex poisoned");
        state.inflight.remove(&seq);
    }
}

pub(crate) struct SeqGuard<'a> {
    tracker: &'a SeqTracker,
    seq: u64,
}

impl SeqGuard<'_> {
    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }
}

impl Drop for SeqGuard<'_> {
    fn drop(&mut self) {
        self.tracker.release(self.seq);
    }
}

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitState {
    Unknown,
    Committed,
}

enum ReceiptOutcome {
    Committed(CommitVersion),
    Aborted(TxCommitted),
}

struct PendingCommit<T> {
    result: T,
    state: CommitState,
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

    pub(crate) async fn clear_req_receipts(
        &self,
        grant_safe: u64,
        cas_safe: u64,
    ) -> Result<(), Error> {
        let (grant_begin, grant_end) =
            self.layout
                .req_clear_range(REQUEST_KIND_GRANT, self.epoch, grant_safe);
        let (cas_begin, cas_end) =
            self.layout
                .req_clear_range(REQUEST_KIND_CAS, self.epoch, cas_safe);
        let max_attempts = self.db.max_attempts();
        let mut tx = self.db.tx(TxOp::ReceiptGc)?;
        for attempt in 1..=max_attempts {
            if let Err(error) = self.fence_leader(&tx).await {
                tx = retry_write(tx, error, attempt, max_attempts, RetryReason::FenceRetry).await?;
                continue;
            }
            tx.clear_range(&grant_begin, &grant_end);
            tx.clear_range(&cas_begin, &cas_end);
            match tx.commit().await {
                Ok(_) => return Ok(()),
                Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
            }
        }
        unreachable!()
    }

    fn prepare_receipt(&self, tx: &Tx, kind: i64, seq: u64) -> Result<(), Error> {
        let key = self.layout.pack_req_key(kind, self.epoch, seq);
        tx.add_read_conflict(&key)?;
        let mut param = [0xFFu8; REQUEST_RECEIPT_LEN + 4];
        param[REQUEST_RECEIPT_LEN..].copy_from_slice(&0u32.to_le_bytes());
        tx.atomic_op(&key, &param, MutationType::SetVersionstampedValue);
        Ok(())
    }

    async fn find_receipt(
        &self,
        tx: &Tx,
        kind: i64,
        seq: u64,
    ) -> Result<Option<CommitVersion>, Error> {
        let key = self.layout.pack_req_key(kind, self.epoch, seq);
        let Some(raw) = tx.get(&key, false).await? else {
            return Ok(None);
        };
        let vs10: [u8; REQUEST_RECEIPT_LEN] = raw
            .as_ref()
            .try_into()
            .map_err(|_| Error::data_loss("bad req receipt length", &key))?;
        Ok(Some(CommitVersion::from_vs10(&vs10)))
    }

    async fn resolve_receipt(
        &self,
        mut tx: Tx,
        kind: i64,
        recovery_kind: RecoveryKind,
        seq: u64,
        state: CommitState,
        missing_msg: &str,
    ) -> Result<ReceiptOutcome, Error> {
        let key = self.layout.pack_req_key(kind, self.epoch, seq);
        loop {
            match self.find_receipt(&tx, kind, seq).await {
                Ok(Some(commit)) => {
                    tx.ok();
                    record_commit_recovery(recovery_kind, RecoveryOutcome::Committed);
                    return Ok(ReceiptOutcome::Committed(commit));
                }
                Ok(None) => {}
                Err(error) => {
                    tx = match retry_recovery(tx, error).await {
                        Ok(tx) => tx,
                        Err(err) => {
                            record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                            return Err(err);
                        }
                    };
                    continue;
                }
            }
            if let Err(error) = self.fence_leader(&tx).await {
                match error {
                    Error::Fdb(fdb_err) => {
                        tx = match tx.on_error(fdb_err, RetryReason::FenceRetry).await {
                            Ok(tx) => tx,
                            Err(err) => {
                                record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                                return Err(err.into());
                            }
                        };
                        continue;
                    }
                    other => {
                        let outcome = if matches!(other, Error::LeadershipLost) {
                            RecoveryOutcome::LeadershipLost
                        } else {
                            RecoveryOutcome::Error
                        };
                        record_commit_recovery(recovery_kind, outcome);
                        tx.fail(&other);
                        return Err(other);
                    }
                }
            }
            match state {
                CommitState::Committed => panic!("{missing_msg}"),
                CommitState::Unknown => {}
            }
            if let Err(error) = tx.add_write_conflict(&key) {
                record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                tx.fail(&error);
                return Err(error);
            }
            match tx.commit().await {
                Ok(committed) => {
                    record_commit_recovery(recovery_kind, RecoveryOutcome::Aborted);
                    return Ok(ReceiptOutcome::Aborted(committed));
                }
                Err(error) => {
                    tx = match error.on_error().await {
                        Ok(tx) => tx,
                        Err(err) => {
                            record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                            return Err(err.into());
                        }
                    };
                }
            }
        }
    }
}

async fn read_meta(tx: &Tx, layout: &Layout, name: Meta, snapshot: bool) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.pack_meta_key(name), snapshot)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))?;
    decode_i64(&raw)
}

async fn retry_write(
    tx: Tx,
    error: Error,
    attempt: usize,
    max_attempts: usize,
    reason: RetryReason,
) -> Result<Tx, Error> {
    match error {
        Error::Fdb(error) if error.is_retryable() => {
            if attempt == max_attempts {
                tx.timeout();
                return Err(Error::Timeout);
            }
            Ok(tx.on_error(error, reason).await?)
        }
        error => {
            tx.fail(&error);
            Err(error)
        }
    }
}

async fn retry_commit(
    error: TxCommitError,
    attempt: usize,
    max_attempts: usize,
) -> Result<Tx, Error> {
    if !error.is_retryable() {
        return Err(error.into_error());
    }
    if attempt == max_attempts {
        error.timeout();
        return Err(Error::Timeout);
    }
    Ok(error.on_error().await?)
}

async fn retry_recovery(tx: Tx, error: Error) -> Result<Tx, Error> {
    match error {
        Error::Fdb(error) => Ok(tx.on_error(error, RetryReason::Retryable).await?),
        error => {
            tx.fail(&error);
            Err(error)
        }
    }
}
