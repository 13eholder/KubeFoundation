use std::future::Future;
use std::sync::Arc;

use foundationdb::api::NetworkAutoStop;
use foundationdb::{Database, FdbError, Transaction};

pub(crate) const MAX_ATTEMPTS: usize = 6;

pub const TRANSACTION_TOO_OLD: i32 = 1007;
pub const NOT_COMMITTED: i32 = 1020;
pub const TRANSACTION_TIMED_OUT: i32 = 1031;
pub const KEY_OUTSIDE_LEGAL_RANGE: i32 = 2004;

pub fn start(cluster_file: &str) -> Result<(NetworkAutoStop, Database), FdbError> {
    let network = unsafe { foundationdb::boot() };
    let database = Database::new(Some(cluster_file))?;
    Ok((network, database))
}

pub struct FDB {
    db: Database,
    _net: Arc<NetworkAutoStop>,
}

impl FDB {
    pub fn new(db: Database, net: Arc<NetworkAutoStop>) -> Self {
        Self { db, _net: net }
    }

    pub(crate) fn transaction(&self) -> Result<Transaction, FdbError> {
        self.db.create_trx()
    }

    pub async fn read<T, Fut>(&self, mut f: impl FnMut(Transaction) -> Fut) -> Result<T, FdbError>
    where
        Fut: Future<Output = Result<T, FdbError>> + Send,
    {
        for attempts in 1..=MAX_ATTEMPTS {
            let tx = self.transaction()?;
            match f(tx).await {
                Err(e) if e.is_retryable() && attempts < MAX_ATTEMPTS => continue,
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
