mod error;
mod tx;

use std::future::Future;
use std::sync::Arc;

pub(crate) use error::{NOT_COMMITTED, TRANSACTION_TIMED_OUT, not_committed_error};
use error::{outcome_from_error, retry_reason_from_fdb};
use foundationdb::api::NetworkAutoStop;
pub(crate) use foundationdb::options::{MutationType, StreamingMode};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, KeySelector, RangeOption};
use tx::TxState;
pub(crate) use tx::{Tx, TxCommitError, TxCommitted};

use crate::Error;
use crate::metrics::{TxOp, TxOutcome, record_tx_retry};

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

    fn create_instrumented_trx(
        &self,
        metrics: TransactionMetrics,
    ) -> Result<Transaction, FdbError> {
        self.db.create_instrumented_trx(metrics).map_err(|err| {
            err.get_fdb_error()
                .expect("create_instrumented_trx returned non-fdb error")
        })
    }

    pub(crate) fn tx(&self, op: TxOp) -> Result<Tx, FdbError> {
        let state = TxState::new(op);
        let inner = self.create_instrumented_trx(state.metrics.clone())?;
        Ok(Tx {
            inner,
            state: Some(state),
        })
    }

    pub(crate) fn reopen_committed(&self, mut committed: TxCommitted) -> Result<Tx, FdbError> {
        let inner = match committed.state.as_mut() {
            Some(state) => {
                state.outcome = None;
                state.attempts += 1;
                self.create_instrumented_trx(state.metrics.clone())?
            }
            None => self.db.create_trx()?,
        };
        Ok(Tx {
            inner,
            state: committed.state,
        })
    }

    pub(crate) async fn read<T, Fut>(
        &self,
        op: TxOp,
        mut f: impl FnMut(Tx) -> Fut,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
    {
        let mut state = TxState::new(op);
        for attempts in 1..=self.max_attempts {
            let inner = match self.create_instrumented_trx(state.metrics.clone()) {
                Ok(inner) => inner,
                Err(err) => {
                    let error = Error::from(err);
                    state.outcome = Some(outcome_from_error(&error));
                    return Err(error);
                }
            };
            let tx = Tx { inner, state: None };
            match f(tx).await {
                Ok(value) => {
                    state.outcome = Some(TxOutcome::Ok);
                    return Ok(value);
                }
                Err(Error::Fdb(e)) if e.is_retryable() && attempts < self.max_attempts => {
                    record_tx_retry(op, retry_reason_from_fdb(&e));
                    state.attempts += 1;
                }
                Err(error) => {
                    state.outcome = Some(outcome_from_error(&error));
                    return Err(error);
                }
            }
        }
        unreachable!()
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, FdbError> {
        self.db.get_main_thread_busyness().await
    }

    pub(crate) async fn health_check(&self) -> Result<(), FdbError> {
        self.db.perform_no_op().await
    }
}
