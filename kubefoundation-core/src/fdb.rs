use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use foundationdb::api::NetworkAutoStop;
use foundationdb::future::{FdbSlice, FdbValues};
use foundationdb::options::{MutationType, StreamingMode, TransactionOption};
use foundationdb::{Database, FdbError, RangeOption, Transaction, TransactionCommitted};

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
