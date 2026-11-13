use std::future::Future;

use bytes::Bytes;
use foundationdb::api::NetworkAutoStop;
use foundationdb::future::FdbValues;
use foundationdb::options::{StreamingMode, TransactionOption};
use foundationdb::{Database, FdbError, RangeOption, Transaction};

pub(crate) const MAX_ATTEMPTS: usize = 6;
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

pub struct Tx<'a> {
    pub(crate) inner: &'a Transaction,
}

impl<'a> Tx<'a> {
    pub(crate) fn new(inner: &'a Transaction) -> Self {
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
}

pub struct FDB {
    db: Database,
}

impl FDB {
    pub fn new(db: Database) -> Self {
        Self { db }
    }

    pub(crate) fn transaction(&self) -> Result<Transaction, FdbError> {
        let tx = self.db.create_trx()?;
        tx.set_option(TransactionOption::Timeout(TRANSACTION_TIMEOUT_MS))?;
        Ok(tx)
    }

    pub async fn read<T, Fut>(&self, mut f: impl FnMut(Transaction) -> Fut) -> Result<T, FdbError>
    where
        Fut: Future<Output = Result<T, FdbError>> + Send,
    {
        for attempts in 1..=MAX_ATTEMPTS {
            let tx = match self.transaction() {
                Err(e) if e.is_maybe_committed() && attempts < MAX_ATTEMPTS => continue,
                other => other?,
            };
            match f(tx).await {
                Err(e) if e.is_maybe_committed() && attempts < MAX_ATTEMPTS => {}
                result => return result,
            }
        }
        unreachable!()
    }

    pub async fn read_version(&self) -> Result<i64, FdbError> {
        self.read(|tx| async move { tx.get_read_version().await })
            .await
    }
}
