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

use foundationdb::options::{ConflictRangeType, MutationType};
use foundationdb::tuple::Subspace;
use foundationdb::{FdbError, Transaction, TransactionCommitError};
pub(crate) use lease::now_ms;
pub use range::fast_path_resource;
use range::read_value;
use tokio::sync::Notify;
pub(crate) use watch::{WatchPage, matches_key};

use crate::Error;
use crate::fdb::{Fdb, MAX_ATTEMPTS};
use crate::layout::{
    Layout, Meta, REQUEST_RECEIPT_LEN, RequestKind, SCHEMA_VERSION, continue_key, decode_i64,
    encode_i64, encode_u64,
};
use crate::rev::{CommitVersion, RevisionCodec};

const SCAN_BATCH: usize = 256;
const SCAN_CONCURRENCY: usize = 8;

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
    member_id: u64,
    db: Fdb,
    layout: Layout,
    codec: RevisionCodec,
    pub(crate) changes: Notify,
    pub(crate) compacted: Notify,
    grant_seq: SeqTracker,
    cas_seq: SeqTracker,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitState {
    Unknown,
    Committed,
}

struct PendingCommit<T> {
    result: T,
    state: CommitState,
}

impl Store {
    pub(crate) async fn bootstrap(db: Fdb, cluster_id: u64) -> Result<Self, Error> {
        let layout = Layout::new(cluster_id);
        let mut tx = db.transaction()?;
        for attempt in 1..=MAX_ATTEMPTS {
            let (base, member_id) = match Self::prepare_bootstrap(&tx, &layout).await {
                Ok(result) => result,
                Err(error) => {
                    tx = retry_write(tx, error, attempt).await?;
                    continue;
                }
            };
            match tx.commit().await {
                Ok(_) => {
                    return Ok(Self {
                        cluster_id,
                        member_id,
                        db,
                        layout,
                        codec: RevisionCodec::new(base),
                        changes: Notify::new(),
                        compacted: Notify::new(),
                        grant_seq: SeqTracker::new(),
                        cas_seq: SeqTracker::new(),
                    });
                }
                Err(error) => tx = retry_commit(error, attempt).await?,
            }
        }
        unreachable!()
    }

    async fn prepare_bootstrap(tx: &Transaction, layout: &Layout) -> Result<(i64, u64), Error> {
        match tx.get(&layout.pack_meta_key(Meta::Base), false).await? {
            None => {
                let base = tx.get_read_version().await?;
                tx.set(&layout.pack_meta_key(Meta::Base), &encode_i64(base));
                tx.set(
                    &layout.pack_meta_key(Meta::Schema),
                    &encode_u64(SCHEMA_VERSION),
                );
                tx.set(&layout.pack_meta_key(Meta::MemberId), &encode_i64(1));
                tx.set(&layout.pack_meta_key(Meta::CompactRevision), &encode_i64(0));
                Ok((base, 1))
            }
            Some(base) => {
                let schema = read_meta(tx, layout, Meta::Schema, false).await?;
                if schema != SCHEMA_VERSION as i64 {
                    tracing::error!(
                        "schema mismatch, expect {}, actual {}",
                        SCHEMA_VERSION,
                        schema
                    );
                    return Err(Error::Internal("schema mismatch".into()));
                }
                let member_id = read_meta(tx, layout, Meta::MemberId, false).await? + 1;
                tx.set(
                    &layout.pack_meta_key(Meta::MemberId),
                    &encode_i64(member_id),
                );
                Ok((decode_i64(&base)?, member_id as u64))
            }
        }
    }

    pub(crate) async fn storage_status(&self) -> Result<(i64, i64), Error> {
        let (begin, end) = Subspace::from(self.cluster_id).range();
        self.db
            .read(|tx| {
                let (begin, end) = (&begin, &end);
                async move {
                    let (rv, size) = futures::try_join!(
                        tx.get_read_version(),
                        tx.get_estimated_range_size_bytes(begin, end),
                    )?;
                    Ok((self.codec.rv_upper(rv), size))
                }
            })
            .await
            .map_err(Error::from)
    }

    pub(crate) fn member_id(&self) -> u64 {
        self.member_id
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub(crate) fn req_safe_seqs(&self) -> (u64, u64) {
        (self.grant_seq.safe_seq(), self.cas_seq.safe_seq())
    }

    pub(crate) async fn clear_req_receipts(
        &self,
        grant_safe: u64,
        cas_safe: u64,
    ) -> Result<(), Error> {
        let (grant_begin, grant_end) =
            self.layout
                .req_clear_range(RequestKind::Grant, self.member_id, grant_safe);
        let (cas_begin, cas_end) =
            self.layout
                .req_clear_range(RequestKind::Cas, self.member_id, cas_safe);
        let mut tx = self.db.transaction()?;
        for attempt in 1..=MAX_ATTEMPTS {
            tx.clear_range(&grant_begin, &grant_end);
            tx.clear_range(&cas_begin, &cas_end);
            match tx.commit().await {
                Ok(_) => return Ok(()),
                Err(error) => tx = retry_commit(error, attempt).await?,
            }
        }
        unreachable!()
    }

    fn prepare_receipt(&self, tx: &Transaction, kind: RequestKind, seq: u64) -> Result<(), Error> {
        let key = self.layout.pack_req_key(kind, self.member_id, seq);
        tx.add_conflict_range(&key, &continue_key(&key), ConflictRangeType::Read)?;
        let mut param = [0xFFu8; REQUEST_RECEIPT_LEN + 4];
        param[REQUEST_RECEIPT_LEN..].copy_from_slice(&0u32.to_le_bytes());
        tx.atomic_op(&key, &param, MutationType::SetVersionstampedValue);
        Ok(())
    }

    async fn find_receipt(
        &self,
        tx: &Transaction,
        kind: RequestKind,
        seq: u64,
    ) -> Result<Option<CommitVersion>, Error> {
        let key = self.layout.pack_req_key(kind, self.member_id, seq);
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
        mut tx: Transaction,
        kind: RequestKind,
        seq: u64,
        state: CommitState,
        missing_msg: &str,
    ) -> Result<Option<CommitVersion>, Error> {
        let key = self.layout.pack_req_key(kind, self.member_id, seq);
        loop {
            match self.find_receipt(&tx, kind, seq).await {
                Ok(Some(commit)) => return Ok(Some(commit)),
                Ok(None) => {}
                Err(error) => {
                    tx = retry_recovery(tx, error).await?;
                    continue;
                }
            }
            match state {
                CommitState::Committed => panic!("{missing_msg}"),
                CommitState::Unknown => {}
            }
            tx.add_conflict_range(&key, &continue_key(&key), ConflictRangeType::Write)?;
            match tx.commit().await {
                Ok(_) => return Ok(None),
                Err(error) => tx = error.on_error().await?,
            }
        }
    }
}

async fn read_meta(
    tx: &Transaction,
    layout: &Layout,
    name: Meta,
    snapshot: bool,
) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.pack_meta_key(name), snapshot)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))?;
    decode_i64(&raw)
}

async fn retry_write(tx: Transaction, error: Error, attempt: usize) -> Result<Transaction, Error> {
    match error {
        Error::Fdb(error) if error.is_retryable() => {
            if attempt == MAX_ATTEMPTS {
                return Err(Error::Timeout);
            }
            Ok(tx.on_error(error).await?)
        }
        error => Err(error),
    }
}

async fn retry_commit(error: TransactionCommitError, attempt: usize) -> Result<Transaction, Error> {
    if !error.is_retryable() {
        return Err(FdbError::from(error).into());
    }
    if attempt == MAX_ATTEMPTS {
        return Err(Error::Timeout);
    }
    Ok(error.on_error().await?)
}

async fn retry_recovery(tx: Transaction, error: Error) -> Result<Transaction, Error> {
    match error {
        Error::Fdb(error) => Ok(tx.on_error(error).await?),
        error => Err(error),
    }
}
