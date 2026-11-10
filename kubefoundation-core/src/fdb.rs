use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use foundationdb::api::NetworkAutoStop;
use foundationdb::{Database, FdbError, Transaction};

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
    Retry,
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

    pub fn db(&self) -> &Database {
        &self.db
    }

    pub async fn read<T>(
        &self,
        mut f: impl for<'a> FnMut(&'a Transaction) -> ReadFuture<'a, T>,
    ) -> Result<T, Error> {
        let deadline = Instant::now() + OP_BUDGET;
        let mut retries = 0usize;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let tx = self.db.create_trx().map_err(Error::from)?;
            match f(&tx).await {
                Ok(Step::Done(t)) => return Ok(t),
                Ok(Step::Continue) => continue,
                Err(e) => {
                    let Error::Fdb(fe) = &e else {
                        return Err(e);
                    };
                    let fe = *fe;
                    retries += 1;
                    if !fe.is_retryable() || retries >= MAX_ATTEMPTS || Instant::now() >= deadline {
                        return Err(e);
                    }
                    tx.on_error(fe).await.map_err(Error::from)?;
                }
            }
        }
    }

    pub async fn write<T>(
        &self,
        mut attempt: impl for<'a> FnMut(&'a Transaction) -> AttemptFuture<'a, T>,
        mut resolve: impl for<'a> FnMut(&'a Transaction, i64) -> ResolveFuture<'a>,
    ) -> Result<T, Error> {
        let deadline = Instant::now() + OP_BUDGET;
        let mut attempts = 0usize;
        loop {
            attempts += 1;
            if attempts > MAX_ATTEMPTS || Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let tx = self.db.create_trx().map_err(Error::from)?;
            match attempt(&tx).await {
                Ok(Attempt::ReadOnly(t)) => return Ok(t),
                Ok(Attempt::Commit {
                    attempt_read_version,
                    finish,
                }) => match self
                    .commit_once(tx, attempt_read_version, finish, &mut resolve)
                    .await?
                {
                    CommitOutcome::Finished(t) => return Ok(t),
                    CommitOutcome::Retry => continue,
                },
                Err(e) => {
                    let Error::Fdb(fe) = &e else {
                        return Err(e);
                    };
                    let fe = *fe;
                    if !fe.is_retryable() || attempts >= MAX_ATTEMPTS || Instant::now() >= deadline
                    {
                        return Err(e);
                    }
                    tx.on_error(fe).await.map_err(Error::from)?;
                }
            }
        }
    }

    async fn commit_once<T>(
        &self,
        tx: Transaction,
        attempt_read_version: i64,
        finish: FinishFn<T>,
        resolve: &mut impl for<'a> FnMut(&'a Transaction, i64) -> ResolveFuture<'a>,
    ) -> Result<CommitOutcome<T>, Error> {
        let vs_fut = tx.get_versionstamp();
        match tx.commit().await {
            Ok(_) => {
                let vs = vs_fut.await.map_err(Error::from)?;
                let bytes = vs.to_vec();
                let vs10: [u8; 10] = bytes[..10].try_into().expect("versionstamp is 10 bytes");
                Ok(CommitOutcome::Finished(finish(&vs10)?))
            }
            Err(commit_err) => {
                if commit_err.is_maybe_committed() {
                    match commit_err.on_error().await {
                        Ok(tx2) => match resolve(&tx2, attempt_read_version).await? {
                            Resolution::Committed(vs10) => {
                                Ok(CommitOutcome::Finished(finish(&vs10)?))
                            }
                            Resolution::NotCommitted => Ok(CommitOutcome::Retry),
                        },
                        Err(_) => Err(Error::CommitUnknown),
                    }
                } else if commit_err.is_retryable() {
                    commit_err.on_error().await.map_err(Error::from)?;
                    Ok(CommitOutcome::Retry)
                } else {
                    Err(Error::from(FdbError::from_code(commit_err.code())))
                }
            }
        }
    }
}
