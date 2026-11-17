use std::future::Future;
use std::sync::Arc;

use foundationdb::api::NetworkAutoStop;
use foundationdb::{Database, FdbError, Transaction};

pub(crate) const MAX_ATTEMPTS: usize = 6;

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
}

impl Fdb {
    pub(crate) fn new(db: Database, net: Arc<NetworkAutoStop>) -> Self {
        Self {
            db: Arc::new(db),
            _net: net,
        }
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
        for attempts in 1..=MAX_ATTEMPTS {
            let tx = self.transaction()?;
            match f(tx).await {
                Err(e) if e.is_retryable() && attempts < MAX_ATTEMPTS => continue,
                result => return result,
            }
        }
        unreachable!()
    }
}
