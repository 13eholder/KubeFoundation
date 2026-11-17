use std::future::Future;
use std::sync::Arc;

use foundationdb::api::NetworkAutoStop;
use foundationdb::{Database, FdbError, Transaction};

pub(crate) const NOT_COMMITTED: i32 = 1020;
pub(crate) const TRANSACTION_TIMED_OUT: i32 = 1031;

pub(crate) fn start(cluster_file: &str) -> Result<(NetworkAutoStop, Database), FdbError> {
    let network = unsafe { foundationdb::boot() };
    let database = Database::new(Some(cluster_file))?;
    Ok((network, database))
}

#[derive(Clone)]
pub(crate) struct Fdb {
    db: Arc<Database>,
    _net: Arc<NetworkAutoStop>,
    max_attempts: usize,
}

impl Fdb {
    pub(crate) fn new(db: Database, net: Arc<NetworkAutoStop>, max_attempts: usize) -> Self {
        Self {
            db: Arc::new(db),
            _net: net,
            max_attempts,
        }
    }

    pub(crate) fn max_attempts(&self) -> usize {
        self.max_attempts
    }

    pub(crate) fn transaction(&self) -> Result<Transaction, FdbError> {
        self.db.create_trx()
    }

    pub(crate) async fn read<T, Fut>(
        &self,
        mut f: impl FnMut(Transaction) -> Fut,
    ) -> Result<T, FdbError>
    where
        Fut: Future<Output = Result<T, FdbError>> + Send,
    {
        for attempts in 1..=self.max_attempts {
            let tx = self.transaction()?;
            match f(tx).await {
                Err(e) if e.is_retryable() && attempts < self.max_attempts => continue,
                result => return result,
            }
        }
        unreachable!()
    }
}
