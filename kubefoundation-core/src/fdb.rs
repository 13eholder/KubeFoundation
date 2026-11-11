use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use foundationdb::api::NetworkAutoStop;
use foundationdb::options::TransactionOption;
use foundationdb::{Database, FdbError, Transaction};
use tokio::time::{Instant, timeout_at};

use crate::error::Error;

pub const MAX_ATTEMPTS: usize = 6;
pub const OP_BUDGET: Duration = Duration::from_secs(5);

pub fn start(cluster_file: &str) -> Result<(NetworkAutoStop, Database), FdbError> {
    let network = unsafe { foundationdb::boot() };
    let database = Database::new(Some(cluster_file))?;
    Ok((network, database))
}

pub enum Step<T> {
    Continue,
    Done(T),
}

pub enum Attempt<T> {
    ReadOnly(T),
    Commit {
        attempt_read_version: i64,
        finish: FinishFn<T>,
    },
}

#[derive(Debug)]
pub enum Resolution {
    Committed([u8; 10]),
    NotCommitted,
}

enum CommitOutcome<T> {
    Finished(T),
    Retry(Transaction),
}
pub type FinishFn<T> = Box<dyn FnOnce(&[u8; 10]) -> Result<T, Error> + Send>;

type ReadFuture<'a, T> = Pin<Box<dyn Future<Output = Result<Step<T>, Error>> + Send + 'a>>;
type AttemptFuture<'a, T> = Pin<Box<dyn Future<Output = Result<Attempt<T>, Error>> + Send + 'a>>;
type ResolveFuture<'a> = Pin<Box<dyn Future<Output = Result<Resolution, Error>> + Send + 'a>>;

pub struct TxRunner {
    db: Database,
}

impl TxRunner {
    pub fn new(db: Database) -> Self {
        Self { db }
    }

    fn transaction(&self, deadline: Instant) -> Result<Transaction, Error> {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or(Error::Timeout)?;
        let tx = self.db.create_trx()?;
        tx.set_option(TransactionOption::Timeout(
            remaining.as_millis().clamp(1, i32::MAX as u128) as i32,
        ))?;
        Ok(tx)
    }

    pub async fn read<S, T>(
        &self,
        mut state: S,
        deadline: Instant,
        mut f: impl for<'a> FnMut(&'a Transaction, &'a mut S) -> ReadFuture<'a, T>,
    ) -> Result<T, Error> {
        let mut retries = 0usize;
        let mut tx = self.transaction(deadline)?;
        loop {
            match timeout_at(deadline, f(&tx, &mut state))
                .await
                .map_err(|_| Error::Timeout)?
            {
                Ok(Step::Done(t)) => return Ok(t),
                Ok(Step::Continue) => tx = self.transaction(deadline)?,
                Err(e) => {
                    let Error::Fdb(fe) = e else {
                        return Err(e);
                    };
                    retries += 1;
                    if !fe.is_retryable() || retries >= MAX_ATTEMPTS {
                        return Err(Error::Fdb(fe));
                    }
                    tx = timeout_at(deadline, tx.on_error(fe))
                        .await
                        .map_err(|_| Error::Timeout)??;
                }
            }
        }
    }

    pub async fn write<S, T>(
        &self,
        mut state: S,
        mut attempt: impl for<'a> FnMut(&'a Transaction, &'a mut S) -> AttemptFuture<'a, T>,
        mut resolve: impl for<'a> FnMut(&'a Transaction, i64, &'a mut S) -> ResolveFuture<'a>,
    ) -> Result<T, Error> {
        let deadline = Instant::now() + OP_BUDGET;
        let mut tx = self.transaction(deadline)?;
        for attempts in 1..=MAX_ATTEMPTS {
            match timeout_at(deadline, attempt(&tx, &mut state))
                .await
                .map_err(|_| Error::Timeout)?
            {
                Ok(Attempt::ReadOnly(t)) => return Ok(t),
                Ok(Attempt::Commit {
                    attempt_read_version,
                    finish,
                }) => match self
                    .commit_once(
                        tx,
                        attempt_read_version,
                        finish,
                        deadline,
                        &mut state,
                        &mut resolve,
                    )
                    .await?
                {
                    CommitOutcome::Finished(t) => return Ok(t),
                    CommitOutcome::Retry(next) => tx = next,
                },
                Err(e) => {
                    let Error::Fdb(fe) = e else {
                        return Err(e);
                    };
                    if !fe.is_retryable() || attempts == MAX_ATTEMPTS {
                        return Err(Error::Fdb(fe));
                    }
                    tx = timeout_at(deadline, tx.on_error(fe))
                        .await
                        .map_err(|_| Error::Timeout)??;
                }
            }
        }
        Err(Error::Timeout)
    }

    async fn commit_once<S, T>(
        &self,
        tx: Transaction,
        attempt_read_version: i64,
        finish: FinishFn<T>,
        deadline: Instant,
        state: &mut S,
        resolve: &mut impl for<'a> FnMut(&'a Transaction, i64, &'a mut S) -> ResolveFuture<'a>,
    ) -> Result<CommitOutcome<T>, Error> {
        let vs_fut = tx.get_versionstamp();
        match timeout_at(deadline, tx.commit())
            .await
            .map_err(|_| Error::CommitUnknown)?
        {
            Ok(_) => {
                let vs = timeout_at(deadline, vs_fut)
                    .await
                    .map_err(|_| Error::CommitUnknown)??;
                let vs10: [u8; 10] = vs[..10].try_into().expect("versionstamp is 10 bytes");
                Ok(CommitOutcome::Finished(finish(&vs10)?))
            }
            Err(commit_err) => {
                if commit_err.code() == 1031 {
                    return Err(Error::CommitUnknown);
                }
                if commit_err.is_maybe_committed() {
                    let tx2 = timeout_at(deadline, commit_err.on_error())
                        .await
                        .map_err(|_| Error::CommitUnknown)?
                        .map_err(|_| Error::CommitUnknown)?;
                    let resolution =
                        timeout_at(deadline, resolve(&tx2, attempt_read_version, state))
                            .await
                            .map_err(|_| Error::CommitUnknown)?
                            .map_err(|e| match e {
                                Error::Fdb(_) | Error::Timeout => Error::CommitUnknown,
                                other => other,
                            })?;
                    match resolution {
                        Resolution::Committed(vs10) => Ok(CommitOutcome::Finished(finish(&vs10)?)),
                        Resolution::NotCommitted => Ok(CommitOutcome::Retry(tx2)),
                    }
                } else if commit_err.is_retryable() {
                    let tx = timeout_at(deadline, commit_err.on_error())
                        .await
                        .map_err(|_| Error::Timeout)??;
                    Ok(CommitOutcome::Retry(tx))
                } else {
                    Err(Error::from(FdbError::from_code(commit_err.code())))
                }
            }
        }
    }
}
