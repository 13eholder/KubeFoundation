use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use foundationdb::api::NetworkAutoStop;
use foundationdb::directory::{Directory, DirectoryLayer, DirectoryOutput};
use foundationdb::options::{MutationType, StreamingMode, TransactionOption};
use foundationdb::{Database, FdbError, RangeOption, Transaction};
use tokio::time::{Instant, timeout_at};

use crate::error::{COMMIT_UNKNOWN_CODE, Error};
use crate::rev::CommitVersion;

pub use foundationdb::Database as FdbDatabase;

pub const MAX_ATTEMPTS: usize = 6;
pub const OP_BUDGET: Duration = Duration::from_secs(5);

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
    Committed(CommitVersion),
    NotCommitted,
}

enum CommitOutcome<T> {
    Finished(T),
    Retry(Transaction),
}

pub type FinishFn<T> = Box<dyn FnOnce(CommitVersion) -> Result<T, Error> + Send>;

type ReadFuture<'a, T> = Pin<Box<dyn Future<Output = Result<Step<T>, Error>> + Send + 'a>>;
type AttemptFuture<'a, T> = Pin<Box<dyn Future<Output = Result<Attempt<T>, Error>> + Send + 'a>>;
type ResolveFuture<'a> = Pin<Box<dyn Future<Output = Result<Resolution, Error>> + Send + 'a>>;

#[derive(Debug)]
pub enum Mutation {
    Set { key: Vec<u8>, value: Vec<u8> },
    SetVersionstampedKey { key: Vec<u8>, value: Vec<u8> },
    SetVersionstampedValue { key: Vec<u8>, value: Vec<u8> },
    Add { key: Vec<u8>, delta: i64 },
}

impl Mutation {
    pub fn size(&self) -> usize {
        match self {
            Self::Add { key, .. } => key.len() + 8,
            Self::Set { key, value }
            | Self::SetVersionstampedKey { key, value }
            | Self::SetVersionstampedValue { key, value } => key.len() + value.len(),
        }
    }
}

pub struct Batch {
    values: foundationdb::future::FdbValues,
}

impl Batch {
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn more(&self) -> bool {
        self.values.more()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
        self.values.iter().map(|kv| (kv.key(), kv.value()))
    }

    pub fn get(&self, index: usize) -> Option<(&[u8], &[u8])> {
        self.values.get(index).map(|kv| (kv.key(), kv.value()))
    }

    pub fn last_key(&self) -> Option<&[u8]> {
        self.values.iter().last().map(|kv| kv.key())
    }
}

pub struct Tx<'a> {
    inner: &'a Transaction,
}

impl<'a> Tx<'a> {
    pub(crate) fn new(inner: &'a Transaction) -> Self {
        Self { inner }
    }

    pub async fn get(&self, key: &[u8], read: Read) -> Result<Option<Bytes>, Error> {
        let value = self
            .inner
            .get(key, matches!(read, Read::Snapshot))
            .await
            .map_err(Error::from)?;
        Ok(value.map(|v| Bytes::from(v.to_vec())))
    }

    pub async fn range(
        &self,
        bounds: (Vec<u8>, Vec<u8>),
        limit: Option<usize>,
        reverse: bool,
    ) -> Result<Batch, Error> {
        let mut opt = RangeOption {
            limit,
            mode: StreamingMode::WantAll,
            ..RangeOption::from(bounds)
        };
        if reverse {
            opt = opt.rev();
        }
        let values = self
            .inner
            .get_range(&opt, 1, true)
            .await
            .map_err(Error::from)?;
        Ok(Batch { values })
    }

    pub async fn read_version(&self) -> Result<i64, Error> {
        self.inner.get_read_version().await.map_err(Error::from)
    }

    pub fn stage(&self, mutations: &[Mutation]) {
        for mutation in mutations {
            match mutation {
                Mutation::Set { key, value } => {
                    self.inner.set(key, value);
                }
                Mutation::SetVersionstampedKey { key, value } => {
                    self.inner
                        .atomic_op(key, value, MutationType::SetVersionstampedKey);
                }
                Mutation::SetVersionstampedValue { key, value } => {
                    self.inner
                        .atomic_op(key, value, MutationType::SetVersionstampedValue);
                }
                Mutation::Add { key, delta } => {
                    self.inner
                        .atomic_op(key, &delta.to_le_bytes(), MutationType::Add);
                }
            }
        }
    }
}

pub async fn open_directory(tx: &Tx<'_>, path: &[String]) -> Result<Vec<u8>, Error> {
    let dir = DirectoryLayer::default()
        .create_or_open(tx.inner, path, None, None)
        .await
        .map_err(|e| Error::Internal(format!("fdb directory open: {e:?}")))?;

    match dir {
        DirectoryOutput::DirectorySubspace(d) => Ok(d.bytes().to_vec()),
        DirectoryOutput::DirectoryPartition(_) => {
            Err(Error::Internal("directory partition unexpected".into()))
        }
    }
}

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
        mut f: impl for<'a> FnMut(&'a Tx<'a>, &'a mut S) -> ReadFuture<'a, T>,
    ) -> Result<T, Error> {
        let mut retries = 0usize;
        let mut tx = self.transaction(deadline)?;
        loop {
            let step = {
                let wrapped = Tx::new(&tx);
                timeout_at(deadline, f(&wrapped, &mut state))
                    .await
                    .map_err(|_| Error::Timeout)?
            };
            match step {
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

    pub async fn read_version(&self) -> Result<i64, Error> {
        self.read((), Instant::now() + OP_BUDGET, |tx, _| {
            Box::pin(async move { Ok(Step::Done(tx.read_version().await?)) })
        })
        .await
    }

    pub async fn write<S, T>(
        &self,
        mut state: S,
        mut attempt: impl for<'a> FnMut(&'a Tx<'a>, &'a mut S) -> AttemptFuture<'a, T>,
        mut resolve: impl for<'a> FnMut(&'a Tx<'a>, i64, &'a mut S) -> ResolveFuture<'a>,
    ) -> Result<T, Error> {
        let deadline = Instant::now() + OP_BUDGET;
        let mut tx = self.transaction(deadline)?;
        for attempts in 1..=MAX_ATTEMPTS {
            let stepped = {
                let wrapped = Tx::new(&tx);
                timeout_at(deadline, attempt(&wrapped, &mut state))
                    .await
                    .map_err(|_| Error::Timeout)?
            };
            match stepped {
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
        resolve: &mut impl for<'a> FnMut(&'a Tx<'a>, i64, &'a mut S) -> ResolveFuture<'a>,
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
                let vs10: [u8; 10] = vs[..10].try_into().map_err(|_| Error::CommitUnknown)?;
                Ok(CommitOutcome::Finished(finish(CommitVersion::from_vs10(
                    &vs10,
                ))?))
            }
            Err(commit_err) => {
                if commit_err.code() == COMMIT_UNKNOWN_CODE {
                    return Err(Error::CommitUnknown);
                }
                if commit_err.is_maybe_committed() {
                    let tx2 = timeout_at(deadline, commit_err.on_error())
                        .await
                        .map_err(|_| Error::CommitUnknown)?
                        .map_err(|_| Error::CommitUnknown)?;
                    let resolution = {
                        let wrapped = Tx::new(&tx2);
                        timeout_at(deadline, resolve(&wrapped, attempt_read_version, state))
                            .await
                            .map_err(|_| Error::CommitUnknown)?
                            .map_err(|e| match e {
                                Error::Fdb(_) | Error::Timeout => Error::CommitUnknown,
                                other => other,
                            })?
                    };
                    match resolution {
                        Resolution::Committed(cv) => Ok(CommitOutcome::Finished(finish(cv)?)),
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
