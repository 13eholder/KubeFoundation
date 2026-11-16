mod compact;
mod lease;
mod range;
mod txn;
mod watch;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

use std::sync::Mutex;

use foundationdb::tuple::Subspace;
use foundationdb::{FdbError, Transaction, TransactionCommitError};
pub(crate) use lease::now_ms;
pub use range::fast_path_resource;
use range::read_value;
use tokio::sync::Notify;
pub(crate) use watch::{WatchPage, matches_key};

use crate::{
    Error, Fdb, Layout, MAX_ATTEMPTS, Meta, RevisionCodec, SCHEMA_VERSION, decode_i64, encode_i64,
    encode_u64,
};

const SCAN_BATCH: usize = 256;
const SCAN_CONCURRENCY: usize = 8;

pub(crate) struct Store {
    cluster_id: u64,
    member_id: u64,
    db: Fdb,
    layout: Layout,
    codec: RevisionCodec,
    pub(crate) changes: Notify,
    retired_grants: Mutex<Vec<[u8; 16]>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitState {
    Unknown,
    Committed,
}

struct PendingCommit<T> {
    read_version: i64,
    result: T,
    state: CommitState,
}

fn new_req_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).expect("getrandom cannot fail in practice");
    id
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
                        retired_grants: Mutex::new(Vec::new()),
                    });
                }
                Err(error) => tx = retry_commit(error, attempt).await?,
            }
        }
        unreachable!()
    }

    async fn prepare_bootstrap(tx: &Transaction, layout: &Layout) -> Result<(i64, u64), Error> {
        match tx.get(&layout.pack_m_key(Meta::Base), false).await? {
            None => {
                let base = tx.get_read_version().await?;
                tx.set(&layout.pack_m_key(Meta::Base), &encode_i64(base));
                tx.set(
                    &layout.pack_m_key(Meta::Schema),
                    &encode_u64(SCHEMA_VERSION),
                );
                tx.set(&layout.pack_m_key(Meta::MemberId), &encode_i64(1));
                tx.set(&layout.pack_m_key(Meta::CompactRev), &encode_i64(0));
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
                tx.set(&layout.pack_m_key(Meta::MemberId), &encode_i64(member_id));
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

    pub(crate) fn retire_grant_receipt(&self, req_id: [u8; 16]) {
        self.retired_grants
            .lock()
            .expect("retired grants mutex poisoned")
            .push(req_id);
    }

    pub(crate) fn take_retired_grants(&self, limit: usize) -> Vec<[u8; 16]> {
        let mut queue = self
            .retired_grants
            .lock()
            .expect("retired grants mutex poisoned");
        let count = queue.len().min(limit);
        queue.drain(..count).collect()
    }

    pub(crate) fn requeue_retired_grants(&self, mut batch: Vec<[u8; 16]>) {
        let mut queue = self
            .retired_grants
            .lock()
            .expect("retired grants mutex poisoned");
        batch.append(&mut *queue);
        *queue = batch;
    }
}

async fn read_meta(
    tx: &Transaction,
    layout: &Layout,
    name: Meta,
    snapshot: bool,
) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.pack_m_key(name), snapshot)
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
