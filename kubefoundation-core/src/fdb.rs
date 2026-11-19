mod error;
mod tx;

use std::future::Future;
use std::sync::Arc;

pub(crate) use error::not_committed_error;
use error::{outcome_from_error, retry_reason_from_fdb};
use foundationdb::api::NetworkAutoStop;
pub(crate) use foundationdb::options::{MutationType, StreamingMode};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, KeySelector, RangeOption};
use tx::TxState;
pub(crate) use tx::{Tx, TxCommitError, TxCommitted};

use crate::Error;
use crate::metrics::{
    RecoveryKind, RecoveryOutcome, RetryReason, TxOp, TxOutcome, record_commit_recovery,
    record_commit_unknown, record_tx_retry,
};
use crate::rev::CommitVersion;

pub(crate) enum WriteStep<T> {
    Commit(T),
    Done(T),
}

pub(crate) enum WitnessPlan<P, R> {
    Commit(P),
    Done(R),
}

pub(crate) enum WitnessStep<P, C, R> {
    Done(R),
    Committed(P, C),
    Retry,
}

pub(crate) enum RecoveryPoll<T> {
    Committed(T),
    Pending,
}

pub(crate) enum CommitResolution<T> {
    Committed(T),
    Aborted(TxCommitted),
}

pub(crate) trait CommitWitness {
    type Committed: Send;
    const NEEDS_VERSIONSTAMP: bool;

    fn kind(&self) -> RecoveryKind;
    fn barrier_key(&self) -> &[u8];
    fn from_versionstamp(cv: Option<CommitVersion>) -> Self::Committed;
    fn probe(
        &self,
        tx: &Tx,
    ) -> impl Future<Output = Result<RecoveryPoll<Self::Committed>, Error>> + Send;
    fn fence(&self, tx: &Tx) -> impl Future<Output = Result<(), Error>> + Send;
}

pub(crate) struct WriteTx<'a> {
    db: &'a Fdb,
    tx: Option<Tx>,
    attempt: usize,
}

impl WriteTx<'_> {
    pub(crate) fn tx(&self) -> &Tx {
        self.tx.as_ref().expect("write transaction missing")
    }

    pub(crate) async fn step<T>(
        &mut self,
        result: Result<WriteStep<T>, Error>,
    ) -> Result<Option<T>, Error> {
        let tx = self.tx.take().expect("write transaction missing");
        match result {
            Ok(WriteStep::Done(value)) => {
                tx.ok();
                Ok(Some(value))
            }
            Ok(WriteStep::Commit(value)) => match tx.commit().await {
                Ok(_) => Ok(Some(value)),
                Err(error) => {
                    let next = self.db.retry_commit(error, self.attempt).await?;
                    self.attempt += 1;
                    self.tx = Some(next);
                    Ok(None)
                }
            },
            Err(error) => {
                let next = self.db.retry_write(tx, error, self.attempt).await?;
                self.attempt += 1;
                self.tx = Some(next);
                Ok(None)
            }
        }
    }

    pub(crate) async fn step_idempotent<T>(
        &mut self,
        result: Result<WriteStep<T>, Error>,
        fetch_versionstamp: bool,
    ) -> Result<Option<(T, Option<CommitVersion>)>, Error> {
        let tx = self.tx.take().expect("write transaction missing");
        match result {
            Ok(WriteStep::Done(value)) => {
                tx.ok();
                Ok(Some((value, None)))
            }
            Ok(WriteStep::Commit(value)) => {
                let versionstamp = fetch_versionstamp.then(|| tx.get_versionstamp());
                match tx.commit().await {
                    Ok(_) => {
                        let commit = match versionstamp {
                            Some(vs) => vs
                                .await
                                .ok()
                                .and_then(|stamp| <[u8; 10]>::try_from(stamp.as_ref()).ok())
                                .map(|vs10| CommitVersion::from_vs10(&vs10)),
                            None => None,
                        };
                        Ok(Some((value, commit)))
                    }
                    Err(error) => {
                        let next = self.db.retry_commit(error, self.attempt).await?;
                        self.attempt += 1;
                        self.tx = Some(next);
                        Ok(None)
                    }
                }
            }
            Err(error) => {
                let next = self.db.retry_write(tx, error, self.attempt).await?;
                self.attempt += 1;
                self.tx = Some(next);
                Ok(None)
            }
        }
    }

    pub(crate) async fn step_witnessed<P, R, W: CommitWitness + Sync>(
        &mut self,
        witness: &W,
        result: Result<WitnessPlan<P, R>, Error>,
    ) -> Result<WitnessStep<P, W::Committed, R>, Error> {
        let mut tx = self.tx.take().expect("write transaction missing");
        let plan = match result {
            Ok(WitnessPlan::Done(done)) => {
                tx.ok();
                return Ok(WitnessStep::Done(done));
            }
            Ok(WitnessPlan::Commit(plan)) => plan,
            Err(error) => {
                let next = self.db.retry_write(tx, error, self.attempt).await?;
                self.attempt += 1;
                self.tx = Some(next);
                return Ok(WitnessStep::Retry);
            }
        };

        let versionstamp = W::NEEDS_VERSIONSTAMP.then(|| tx.get_versionstamp());
        match tx.commit().await {
            Ok(committed) => {
                if let Some(vs) = versionstamp {
                    if let Ok(stamp) = vs.await {
                        let vs10 = stamp
                            .as_ref()
                            .try_into()
                            .expect("committed versionstamp must contain 10 bytes");
                        let value = W::from_versionstamp(Some(CommitVersion::from_vs10(vs10)));
                        return Ok(WitnessStep::Committed(plan, value));
                    }
                    record_commit_unknown(witness.kind());
                    tx = committed.reset();
                } else {
                    return Ok(WitnessStep::Committed(plan, W::from_versionstamp(None)));
                }
            }
            Err(error) if error.is_retryable_not_committed() => {
                let next = self.db.retry_commit(error, self.attempt).await?;
                self.attempt += 1;
                self.tx = Some(next);
                return Ok(WitnessStep::Retry);
            }
            Err(error) if error.is_maybe_committed() => {
                record_commit_unknown(witness.kind());
                tx = error.on_error().await?;
            }
            Err(error) => return Err(error.into_error()),
        }

        match self.db.resolve_commit(tx, witness).await? {
            CommitResolution::Committed(value) => Ok(WitnessStep::Committed(plan, value)),
            CommitResolution::Aborted(committed) => {
                if self.attempt == self.db.max_attempts {
                    committed.timeout();
                    return Err(Error::Timeout);
                }
                let next = self.db.reopen_tx(committed)?;
                self.attempt += 1;
                self.tx = Some(next);
                Ok(WitnessStep::Retry)
            }
        }
    }
}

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

    pub(crate) fn reopen_tx(&self, mut committed: TxCommitted) -> Result<Tx, FdbError> {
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

    pub(crate) fn write_tx(&self, op: TxOp) -> Result<WriteTx<'_>, Error> {
        let tx = self.tx(op)?;
        Ok(WriteTx {
            db: self,
            tx: Some(tx),
            attempt: 1,
        })
    }

    pub(crate) async fn resolve_commit<W: CommitWitness>(
        &self,
        mut tx: Tx,
        witness: &W,
    ) -> Result<CommitResolution<W::Committed>, Error> {
        let kind = witness.kind();
        loop {
            match witness.probe(&tx).await {
                Ok(RecoveryPoll::Committed(value)) => {
                    tx.ok();
                    record_commit_recovery(kind, RecoveryOutcome::Committed);
                    return Ok(CommitResolution::Committed(value));
                }
                Ok(RecoveryPoll::Pending) => {}
                Err(error) => {
                    tx = match error {
                        Error::Fdb(fdb_err) => {
                            match tx.on_error(fdb_err, RetryReason::Retryable).await {
                                Ok(tx) => tx,
                                Err(err) => {
                                    record_commit_recovery(kind, RecoveryOutcome::Error);
                                    return Err(err.into());
                                }
                            }
                        }
                        other => {
                            record_commit_recovery(kind, RecoveryOutcome::Error);
                            tx.fail(&other);
                            return Err(other);
                        }
                    };
                    continue;
                }
            }

            if let Err(error) = witness.fence(&tx).await {
                match error {
                    Error::Fdb(fdb_err) => {
                        tx = match tx.on_error(fdb_err, RetryReason::FenceRetry).await {
                            Ok(tx) => tx,
                            Err(err) => {
                                record_commit_recovery(kind, RecoveryOutcome::Error);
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
                        record_commit_recovery(kind, outcome);
                        tx.fail(&other);
                        return Err(other);
                    }
                }
            }

            if let Err(error) = tx.add_write_conflict(witness.barrier_key()) {
                record_commit_recovery(kind, RecoveryOutcome::Error);
                tx.fail(&error);
                return Err(error);
            }

            match tx.commit().await {
                Ok(committed) => {
                    record_commit_recovery(kind, RecoveryOutcome::Aborted);
                    return Ok(CommitResolution::Aborted(committed));
                }
                Err(error) => {
                    tx = match error.on_error().await {
                        Ok(tx) => tx,
                        Err(err) => {
                            record_commit_recovery(kind, RecoveryOutcome::Error);
                            return Err(err.into());
                        }
                    };
                }
            }
        }
    }

    pub(crate) async fn retry_write(
        &self,
        tx: Tx,
        error: Error,
        attempt: usize,
    ) -> Result<Tx, Error> {
        match error {
            Error::Fdb(error) if error.is_retryable() => {
                if attempt == self.max_attempts {
                    tx.timeout();
                    return Err(Error::Timeout);
                }
                Ok(tx.on_error(error, RetryReason::Retryable).await?)
            }
            error => {
                tx.fail(&error);
                Err(error)
            }
        }
    }

    pub(crate) async fn retry_commit(
        &self,
        error: TxCommitError,
        attempt: usize,
    ) -> Result<Tx, Error> {
        if !error.is_retryable() {
            return Err(error.into_error());
        }
        if attempt == self.max_attempts {
            error.timeout();
            return Err(Error::Timeout);
        }
        Ok(error.on_error().await?)
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, FdbError> {
        self.db.get_main_thread_busyness().await
    }

    pub(crate) async fn health_check(&self) -> Result<(), FdbError> {
        self.db.perform_no_op().await
    }
}
