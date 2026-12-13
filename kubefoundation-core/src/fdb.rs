mod error;
mod tx;

use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use error::retry_reason_from_fdb;
use foundationdb::api::{FdbApiBuilder, NetworkAutoStop};
pub(crate) use foundationdb::future::FdbValues;
pub(crate) use foundationdb::options::{
    MutationType, NetworkOption, StreamingMode, TransactionOption,
};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, RangeOption};
use futures::future::{BoxFuture, try_join_all};
use tokio::time::{Instant, timeout, timeout_at};
pub(crate) use tx::{Tx, TxOp};
use tx::{TxGuard, apply_tx_timeout};

use crate::Error;
use crate::config::FdbConfig;
use crate::metrics::{RetryReason, record_tx_phase, record_tx_retry};
use crate::rev::CommitVersion;

pub(crate) const SINGLE_OP_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const BATCH_OP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ATTEMPTS: u32 = 6;
const VERSIONSTAMP_TIMEOUT: Duration = Duration::from_secs(1);
pub(crate) const FDB_MAX_TX_BYTES: i64 = 9_500_000;
pub(crate) const FDB_BATCH_TX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxBudget {
    Op,
    Deadline(Instant),
}

impl TxBudget {
    pub(crate) fn batch_op() -> Self {
        Self::Deadline(Instant::now() + BATCH_OP_TIMEOUT)
    }

    fn deadline(self) -> Instant {
        match self {
            TxBudget::Op => Instant::now() + SINGLE_OP_TIMEOUT,
            TxBudget::Deadline(deadline) => deadline,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WritePolicy {
    AtMostOnce,
    ReplaySafe,
}

pub(crate) enum WriteStep<T> {
    Commit(T),
    Done(T),
}

pub(crate) enum StampedWrite<T> {
    Skipped(T),
    Committed { value: T, commit: CommitVersion },
}

enum WriteOut<T> {
    Skipped(T),
    Plain(T),
    Stamped { value: T, commit: CommitVersion },
}

pub(crate) trait CommitHook<T> {
    fn on_before_commit(&mut self, value: &T);
    fn on_not_committed(&mut self);
}

struct NoopHook;

impl<T> CommitHook<T> for NoopHook {
    fn on_before_commit(&mut self, _value: &T) {}

    fn on_not_committed(&mut self) {}
}

enum CommitMode {
    Plain,
    Stamped,
}

struct WriteSpec {
    op: TxOp,
    policy: WritePolicy,
    mode: CommitMode,
    budget: TxBudget,
}

fn check_budget(deadline: Instant, guard: &mut TxGuard) -> Result<(), Error> {
    if Instant::now() >= deadline {
        guard.fail(&Error::Timeout);
        return Err(Error::Timeout);
    }
    Ok(())
}

pub(crate) async fn timeout_opt<F>(deadline: Option<Instant>, fut: F) -> Option<F::Output>
where
    F: Future,
{
    match deadline {
        Some(deadline) => timeout_at(deadline, fut).await.ok(),
        None => Some(fut.await),
    }
}

async fn run_at<T>(
    deadline: Instant,
    fut: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match timeout_at(deadline, fut).await {
        Ok(Ok(val)) if Instant::now() < deadline => Ok(val),
        Ok(Err(err)) => Err(err),
        Ok(Ok(_)) | Err(_) => Err(Error::Timeout),
    }
}

async fn drive_retry(
    guard: &mut TxGuard,
    deadline: Instant,
    reason: RetryReason,
    on_error: impl Future<Output = Result<Tx, FdbError>>,
) -> Result<Tx, Error> {
    if guard.attempts() >= MAX_ATTEMPTS || Instant::now() >= deadline {
        guard.fail(&Error::Timeout);
        return Err(Error::Timeout);
    }
    record_tx_retry(guard.op().as_str(), reason);
    guard.inc_attempt();
    let Ok(on_err_res) = timeout_at(deadline, on_error).await else {
        guard.fail(&Error::Timeout);
        return Err(Error::Timeout);
    };
    let next = match on_err_res {
        Ok(next) => next,
        Err(err) => {
            let error = Error::from(err);
            guard.fail(&error);
            return Err(error);
        }
    };
    check_budget(deadline, guard)?;
    Ok(next)
}

fn detect_loaded_client_library() -> Option<String> {
    let maps = std::fs::read("/proc/self/maps").ok()?;
    for raw_line in maps.split(|&b| b == b'\n') {
        let Ok(line) = std::str::from_utf8(raw_line) else {
            continue;
        };
        let mut fields = line.split_whitespace();
        let _addr = fields.next();
        let _perms = fields.next();
        let _offset = fields.next();
        let _dev = fields.next();
        let _inode = fields.next();
        let Some(first_path) = fields.next() else {
            continue;
        };
        let path_start = first_path.as_ptr() as usize - line.as_ptr() as usize;
        let path = line[path_start..].trim();
        let p = Path::new(path);
        if p.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("libfdb_c.so"))
            && p.is_file()
        {
            return Some(path.to_string());
        }
    }
    None
}

fn resolve_client_library(configured: Option<&str>) -> Result<String, Error> {
    let path = match configured {
        Some(path) => path.to_string(),
        None => detect_loaded_client_library().ok_or_else(|| {
            Error::Config(
                "failed to locate loaded libfdb_c.so; set fdb.external_client_library".into(),
            )
        })?,
    };
    if !Path::new(&path).is_file() {
        return Err(Error::Config(format!(
            "fdb external_client_library not found: {path}"
        )));
    }
    Ok(path)
}

#[derive(PartialEq, Eq)]
struct FdbNetworkKey {
    client_threads: usize,
    external_client_library: Option<String>,
    client_tmp_dir: Option<String>,
}

pub(crate) fn start(config: &FdbConfig) -> Result<(Arc<NetworkAutoStop>, Vec<Database>), Error> {
    static NET: Mutex<Option<(FdbNetworkKey, Arc<NetworkAutoStop>)>> = Mutex::new(None);
    if let Some(tmp_dir) = config.client_tmp_dir.as_deref()
        && !Path::new(tmp_dir).is_dir()
    {
        return Err(Error::Config(format!(
            "fdb client_tmp_dir not found: {tmp_dir}"
        )));
    }
    let ext_lib = if config.client_threads > 1 || config.external_client_library.is_some() {
        Some(resolve_client_library(
            config.external_client_library.as_deref(),
        )?)
    } else {
        None
    };
    let desired = FdbNetworkKey {
        client_threads: config.client_threads,
        external_client_library: ext_lib.clone(),
        client_tmp_dir: config.client_tmp_dir.clone(),
    };
    let network = {
        let mut slot = NET.lock().expect("fdb network lock poisoned");
        if let Some((active, net)) = slot.as_ref() {
            if *active != desired {
                return Err(Error::Config(
                    "fdb network already started with different options".into(),
                ));
            }
            Arc::clone(net)
        } else {
            let mut builder = FdbApiBuilder::default().build()?;
            if let Some(tmp_dir) = config.client_tmp_dir.as_deref() {
                builder = builder.set_option(NetworkOption::ClientTmpDir(tmp_dir.to_string()))?;
            }
            if let Some(lib_path) = ext_lib {
                builder = builder
                    .set_option(NetworkOption::DisableLocalClient)?
                    .set_option(NetworkOption::ExternalClientLibrary(lib_path))?
                    .set_option(NetworkOption::ClientThreadsPerVersion(
                        config.client_threads as i32,
                    ))?;
            }
            let net = Arc::new(unsafe { builder.boot()? });
            *slot = Some((desired, Arc::clone(&net)));
            net
        }
    };
    let mut databases = Vec::with_capacity(config.client_threads);
    for _ in 0..config.client_threads {
        databases.push(Database::new(Some(&config.cluster_file))?);
    }
    Ok((network, databases))
}

#[derive(Clone)]
pub(crate) struct Fdb {
    dbs: Arc<[Database]>,
    next: Arc<AtomicUsize>,
    _net: Arc<NetworkAutoStop>,
}

impl Fdb {
    pub(crate) fn new(dbs: Vec<Database>, net: Arc<NetworkAutoStop>) -> Self {
        assert!(!dbs.is_empty(), "fdb requires at least one database");
        Self {
            dbs: dbs.into(),
            next: Arc::new(AtomicUsize::new(0)),
            _net: net,
        }
    }

    fn pick_db(&self) -> &Database {
        if self.dbs.len() == 1 {
            &self.dbs[0]
        } else {
            let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.dbs.len();
            &self.dbs[idx]
        }
    }

    fn create_instrumented_trx(
        &self,
        metrics: TransactionMetrics,
    ) -> Result<Transaction, FdbError> {
        self.pick_db()
            .create_instrumented_trx(metrics)
            .map_err(|err| {
                err.get_fdb_error()
                    .expect("create_instrumented_trx returned non-fdb error")
            })
    }

    fn init_tx(&self, op: TxOp, budget: TxBudget) -> Result<(Tx, TxGuard, Instant), Error> {
        let mut guard = TxGuard::new(op);
        let deadline = budget.deadline();
        let inner = match self.create_instrumented_trx(guard.metrics()) {
            Ok(inner) => inner,
            Err(err) => {
                let error = Error::from(err);
                guard.fail(&error);
                return Err(error);
            }
        };
        if let Err(err) = apply_tx_timeout(&inner, deadline) {
            guard.fail(&err);
            return Err(err);
        }
        Ok((Tx::new(inner), guard, deadline))
    }

    pub(crate) async fn read<C, T, F>(
        &self,
        op: TxOp,
        budget: TxBudget,
        ctx: &C,
        mut f: F,
    ) -> Result<T, Error>
    where
        C: Sync + ?Sized,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<T, Error>>,
    {
        let (mut tx, mut guard, deadline) = self.init_tx(op, budget)?;
        loop {
            let exec_started = Instant::now();
            let res = run_at(deadline, f(&tx, ctx)).await;
            record_tx_phase(op.as_str(), "exec", exec_started.elapsed());
            match res {
                Ok(value) => {
                    guard.ok();
                    return Ok(value);
                }
                Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                    let reason = retry_reason_from_fdb(&fdb_err);
                    tx = drive_retry(&mut guard, deadline, reason, tx.on_error(fdb_err)).await?;
                }
                Err(error) => {
                    guard.fail(&error);
                    return Err(error);
                }
            }
        }
    }

    pub(crate) async fn write<C, T, F>(
        &self,
        op: TxOp,
        policy: WritePolicy,
        budget: TxBudget,
        ctx: &C,
        f: F,
    ) -> Result<T, Error>
    where
        C: Sync + ?Sized,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        let mut hook = NoopHook;
        match self
            .write_inner(
                WriteSpec {
                    op,
                    policy,
                    mode: CommitMode::Plain,
                    budget,
                },
                ctx,
                &mut hook,
                f,
            )
            .await?
        {
            WriteOut::Skipped(value) | WriteOut::Plain(value) | WriteOut::Stamped { value, .. } => {
                Ok(value)
            }
        }
    }

    pub(crate) async fn write_stamped<C, T, F>(
        &self,
        op: TxOp,
        policy: WritePolicy,
        budget: TxBudget,
        ctx: &C,
        f: F,
    ) -> Result<StampedWrite<T>, Error>
    where
        C: Sync + ?Sized,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        let mut hook = NoopHook;
        self.write_stamped_with_hook(op, policy, budget, ctx, &mut hook, f)
            .await
    }

    pub(crate) async fn write_stamped_with_hook<C, T, H, F>(
        &self,
        op: TxOp,
        policy: WritePolicy,
        budget: TxBudget,
        ctx: &C,
        hook: &mut H,
        f: F,
    ) -> Result<StampedWrite<T>, Error>
    where
        C: Sync + ?Sized,
        H: CommitHook<T>,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        match self
            .write_inner(
                WriteSpec {
                    op,
                    policy,
                    mode: CommitMode::Stamped,
                    budget,
                },
                ctx,
                hook,
                f,
            )
            .await?
        {
            WriteOut::Skipped(value) => Ok(StampedWrite::Skipped(value)),
            WriteOut::Stamped { value, commit } => Ok(StampedWrite::Committed { value, commit }),
            WriteOut::Plain(_) => unreachable!("stamped mode produces versionstamp"),
        }
    }

    async fn write_inner<C, T, H, F>(
        &self,
        spec: WriteSpec,
        ctx: &C,
        hook: &mut H,
        mut f: F,
    ) -> Result<WriteOut<T>, Error>
    where
        C: Sync + ?Sized,
        H: CommitHook<T>,
        F: for<'a> FnMut(&'a Tx, &'a C) -> BoxFuture<'a, Result<WriteStep<T>, Error>>,
    {
        let (mut tx, mut guard, deadline) = self.init_tx(spec.op, spec.budget)?;

        loop {
            let exec_started = Instant::now();
            let step_res = run_at(deadline, f(&tx, ctx)).await;
            record_tx_phase(spec.op.as_str(), "exec", exec_started.elapsed());
            let value = match step_res {
                Ok(WriteStep::Done(value)) => {
                    guard.ok();
                    return Ok(WriteOut::Skipped(value));
                }
                Ok(WriteStep::Commit(value)) => value,
                Err(Error::Fdb(fdb_err)) if fdb_err.is_retryable() => {
                    let reason = retry_reason_from_fdb(&fdb_err);
                    tx = drive_retry(&mut guard, deadline, reason, tx.on_error(fdb_err)).await?;
                    continue;
                }
                Err(error) => {
                    guard.fail(&error);
                    return Err(error);
                }
            };

            let Ok(pre_commit) = timeout_at(deadline, async {
                let track_size = guard.tracks_approx_size();
                let check_size = track_size || tx.estimated_bytes() > FDB_BATCH_TX_BYTES;
                if check_size && let Ok(size) = tx.get_approximate_size().await {
                    if track_size {
                        guard.record_approx_size(size);
                    }
                    if size > FDB_MAX_TX_BYTES {
                        return Err(Error::RequestTooLarge);
                    }
                }
                let versionstamp =
                    matches!(spec.mode, CommitMode::Stamped).then(|| tx.get_versionstamp());
                hook.on_before_commit(&value);
                let commit_started = Instant::now();
                let commit_res = tx.commit().await;
                record_tx_phase(spec.op.as_str(), "commit", commit_started.elapsed());
                Ok((commit_res, versionstamp))
            })
            .await
            else {
                guard.fail(&Error::Timeout);
                return Err(Error::Timeout);
            };
            let (commit_res, versionstamp) = match pre_commit {
                Ok(pair) => pair,
                Err(err) => {
                    guard.fail(&err);
                    return Err(err);
                }
            };

            match commit_res {
                Ok(_committed) => match versionstamp {
                    Some(vs) => match timeout(VERSIONSTAMP_TIMEOUT, vs).await {
                        Ok(Ok(stamp)) => {
                            let vs10: [u8; 10] = stamp
                                .as_ref()
                                .try_into()
                                .expect("committed versionstamp must contain 10 bytes");
                            guard.ok();
                            return Ok(WriteOut::Stamped {
                                value,
                                commit: CommitVersion::from_vs10(&vs10),
                            });
                        }
                        Ok(Err(_)) | Err(_) => {
                            guard.fail(&Error::Timeout);
                            return Err(Error::Timeout);
                        }
                    },
                    None => {
                        guard.ok();
                        return Ok(WriteOut::Plain(value));
                    }
                },
                Err(error) => {
                    if !error.is_maybe_committed() {
                        hook.on_not_committed();
                    }
                    let can_retry = match spec.policy {
                        WritePolicy::AtMostOnce => error.is_retryable_not_committed(),
                        WritePolicy::ReplaySafe => error.is_retryable(),
                    };
                    if !can_retry {
                        if spec.policy == WritePolicy::AtMostOnce && error.is_maybe_committed() {
                            guard.fail(&Error::Timeout);
                            return Err(Error::Timeout);
                        }
                        let err = error.into_error();
                        guard.fail(&err);
                        return Err(err);
                    }
                    let reason = retry_reason_from_fdb(&error);
                    tx = drive_retry(&mut guard, deadline, reason, error.on_error()).await?;
                }
            }
        }
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, FdbError> {
        let values = try_join_all(self.dbs.iter().map(Database::get_main_thread_busyness)).await?;
        Ok(values.into_iter().fold(0.0_f64, f64::max))
    }

    pub(crate) async fn health_check(&self) -> Result<(), FdbError> {
        try_join_all(self.dbs.iter().map(Database::perform_no_op)).await?;
        Ok(())
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Fdb {
    pub(crate) fn tx(&self, op: TxOp) -> Result<Tx, FdbError> {
        let _ = op;
        let inner = self.create_instrumented_trx(TransactionMetrics::new())?;
        Ok(Tx::new(inner))
    }
}

#[cfg(test)]
#[path = "../tests/unit/fdb.rs"]
mod tests;
