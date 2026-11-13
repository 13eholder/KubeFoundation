use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use foundationdb::api::NetworkAutoStop;
use foundationdb::future::{FdbSlice, FdbValues};
use foundationdb::options::{MutationType, StreamingMode, TransactionOption};
use foundationdb::{Database, FdbError, RangeOption, Transaction, TransactionCommitted};

use crate::error::Error;

pub(crate) const MAX_ATTEMPTS: usize = 6;
pub(crate) const TRANSACTION_TIMEOUT_CODE: i32 = 1031;
const TRANSACTION_TIMEOUT_MS: i32 = 5_000;

pub fn start(cluster_file: &str) -> Result<(NetworkAutoStop, Database), FdbError> {
    let network = unsafe { foundationdb::boot() };
    let database = Database::new(Some(cluster_file))?;
    Ok((network, database))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    Tracked,
    Snapshot,
}

pub struct Tx {
    pub(crate) inner: Transaction,
}

impl Tx {
    pub(crate) fn new(inner: Transaction) -> Self {
        Self { inner }
    }

    pub async fn get(&self, key: &[u8], read: Read) -> Result<Option<Bytes>, FdbError> {
        let value = self.inner.get(key, matches!(read, Read::Snapshot)).await?;
        Ok(value.map(Bytes::from_owner))
    }

    pub async fn range(
        &self,
        bounds: (Vec<u8>, Vec<u8>),
        limit: Option<usize>,
        reverse: bool,
    ) -> Result<FdbValues, FdbError> {
        let mut opt = RangeOption {
            limit,
            mode: StreamingMode::WantAll,
            ..RangeOption::from(bounds)
        };
        if reverse {
            opt = opt.rev();
        }
        self.inner.get_range(&opt, 1, true).await
    }

    pub async fn read_version(&self) -> Result<i64, FdbError> {
        self.inner.get_read_version().await
    }

    pub fn set(&self, key: &[u8], value: &[u8]) {
        self.inner.set(key, value);
    }

    pub fn atomic_op(&self, key: &[u8], param: &[u8], op: MutationType) {
        self.inner.atomic_op(key, param, op);
    }

    pub fn get_versionstamp(
        &self,
    ) -> impl Future<Output = Result<FdbSlice, FdbError>> + Send + Sync + Unpin + use<> {
        self.inner.get_versionstamp()
    }

    pub async fn commit(self) -> Result<TransactionCommitted, FdbError> {
        self.inner.commit().await.map_err(FdbError::from)
    }
}

pub enum Commit {
    Committed(FdbSlice),
    Retry,
    Unknown,
}

pub struct Attempt {
    pub attempts: usize,
    pub unknown: Option<(i64, bool)>,
}

impl Attempt {
    pub fn transaction(&mut self, db: &FDB) -> Result<Option<Tx>, FdbError> {
        loop {
            if self.attempts == MAX_ATTEMPTS {
                return Ok(None);
            }
            self.attempts += 1;
            match db.transaction() {
                Err(e) if e.is_maybe_committed() && self.attempts < MAX_ATTEMPTS => {}
                other => return other.map(Some),
            }
        }
    }

    pub fn uncertain(&self) -> Option<i64> {
        self.unknown.map(|(read_version, _)| read_version)
    }

    pub fn not_found(&mut self) {
        if self.unknown.is_some_and(|(_, in_flight)| !in_flight) {
            self.unknown = None;
        }
    }

    pub fn retry(&self, error: FdbError) -> bool {
        error.is_maybe_committed() && self.attempts < MAX_ATTEMPTS
    }

    pub async fn commit(&mut self, tx: Tx, read_version: i64) -> Result<Commit, FdbError> {
        let versionstamp = tx.get_versionstamp();
        match tx.commit().await {
            Ok(_committed) => Ok(match versionstamp.await {
                Ok(stamp) => Commit::Committed(stamp),
                Err(_) => Commit::Unknown,
            }),
            Err(e) if e.is_maybe_committed() => {
                let (previous, in_flight) = self.unknown.unwrap_or((read_version, false));
                self.unknown = Some((previous.min(read_version), in_flight || e.code() != 1021));
                Ok(if self.attempts == MAX_ATTEMPTS {
                    Commit::Unknown
                } else {
                    Commit::Retry
                })
            }
            Err(e) if e.code() == TRANSACTION_TIMEOUT_CODE || self.unknown.is_some() => {
                Ok(Commit::Unknown)
            }
            Err(e) => Err(e),
        }
    }
}

pub struct FDB {
    db: Database,
    _net: Arc<NetworkAutoStop>,
}

impl FDB {
    pub fn new(db: Database, net: Arc<NetworkAutoStop>) -> Self {
        Self { db, _net: net }
    }

    pub(crate) fn transaction(&self) -> Result<Tx, FdbError> {
        let tx = self.db.create_trx()?;
        tx.set_option(TransactionOption::Timeout(TRANSACTION_TIMEOUT_MS))?;
        Ok(Tx::new(tx))
    }

    pub async fn write<'a, T, Fut>(
        &'a self,
        f: impl FnOnce(&'a FDB, Attempt) -> Fut,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
    {
        f(
            self,
            Attempt {
                attempts: 0,
                unknown: None,
            },
        )
        .await
    }

    pub async fn read<T, Fut>(&self, mut f: impl FnMut(Tx) -> Fut) -> Result<T, FdbError>
    where
        Fut: Future<Output = Result<T, FdbError>> + Send,
    {
        for attempts in 1..=MAX_ATTEMPTS {
            let tx = self.transaction()?;
            match f(tx).await {
                Err(e) if e.is_maybe_committed() && attempts < MAX_ATTEMPTS => continue,
                result => return result,
            }
        }
        unreachable!()
    }

    pub async fn read_version(&self) -> Result<i64, FdbError> {
        self.read(|tx| async move { tx.read_version().await }).await
    }
}
