// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! FoundationDB client bootstrap, connection pooling, transaction primitives, and retry driver.
//!
//! This module is the sole owner of the FDB network lifecycle and `Database`/`Transaction`
//! handles, enforcing bounded retry budgets and [`WritePolicy::AtMostOnce`] vs
//! [`WritePolicy::ReplaySafe`] commit semantics.

mod error;
mod tx;

use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use bytes::Bytes;
use error::retry_reason_from_fdb;
use foundationdb::api::{FdbApiBuilder, NetworkAutoStop};
use foundationdb::future::FdbSlice;
pub(crate) use foundationdb::future::FdbValues;
pub(crate) use foundationdb::options::{
    MutationType, NetworkOption, StreamingMode, TransactionOption,
};
use foundationdb::{Database, Transaction, TransactionMetrics};
pub(crate) use foundationdb::{FdbError, RangeOption};
use futures::future::{BoxFuture, try_join_all};
use tokio::time::{Instant, timeout, timeout_at};
pub(crate) use tx::{Tx, TxOp};
use tx::{TxCommitError, TxCommitted, TxGuard, apply_tx_timeout};

use crate::Error;
use crate::config::FdbConfig;
use crate::metrics::{RetryReason, record_tx_phase, record_tx_retry};
use crate::rev::CommitVersion;

pub(crate) const SINGLE_OP_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const BATCH_OP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ATTEMPTS: u32 = 6;
const VERSIONSTAMP_TIMEOUT: Duration = Duration::from_secs(1);
// Safety margin below FDB's 10 MiB hard transaction size limit.
pub(crate) const FDB_MAX_TX_BYTES: i64 = 9_500_000;
// Soft per-transaction byte budget for batched background writes.
pub(crate) const FDB_BATCH_TX_BYTES: usize = 4 * 1024 * 1024;

/// Wall-clock retry budget for a logical FDB operation (`Op` = 5s, `batch_op()` = 10s).
///
/// The derived deadline is applied to FDB once at transaction creation and preserved across `on_error()`.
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

/// Commit-error retry policy for FDB write transactions.
///
/// - `AtMostOnce`: forbids replay on `is_maybe_committed()` and returns [`Error::Timeout`].
/// - `ReplaySafe`: retries all `is_retryable()` commit errors; the write closure must be idempotent.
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

enum CommitOutcome<T> {
    Committed(T),
    Failed(TxCommitError),
}

async fn commit_with_deadline(
    tx: Tx,
    op: TxOp,
    deadline: Instant,
) -> Result<Result<TxCommitted, TxCommitError>, Error> {
    let Ok(commit_res) = timeout_at(deadline, async {
        let commit_started = Instant::now();
        let res = tx.commit().await;
        record_tx_phase(op.as_str(), "commit", commit_started.elapsed());
        res
    })
    .await
    else {
        return Err(Error::Timeout);
    };
    Ok(commit_res)
}

trait WriteMode<T> {
    type Output;

    fn skipped(value: T) -> Self::Output;

    async fn commit(
        tx: Tx,
        op: TxOp,
        deadline: Instant,
        value: T,
    ) -> Result<CommitOutcome<Self::Output>, Error>;
}

struct PlainMode;

impl<T> WriteMode<T> for PlainMode {
    type Output = T;

    fn skipped(value: T) -> Self::Output {
        value
    }

    async fn commit(
        tx: Tx,
        op: TxOp,
        deadline: Instant,
        value: T,
    ) -> Result<CommitOutcome<Self::Output>, Error> {
        match commit_with_deadline(tx, op, deadline).await? {
            Ok(_committed) => Ok(CommitOutcome::Committed(value)),
            Err(error) => Ok(CommitOutcome::Failed(error)),
        }
    }
}

struct StampedMode;

impl<T> WriteMode<T> for StampedMode {
    type Output = StampedWrite<T>;

    fn skipped(value: T) -> Self::Output {
        StampedWrite::Skipped(value)
    }

    async fn commit(
        tx: Tx,
        op: TxOp,
        deadline: Instant,
        value: T,
    ) -> Result<CommitOutcome<Self::Output>, Error> {
        // Must register the versionstamp future before `tx.commit()` consumes the transaction.
        let versionstamp = tx.get_versionstamp();
        match commit_with_deadline(tx, op, deadline).await? {
            Ok(_committed) => match timeout(VERSIONSTAMP_TIMEOUT, versionstamp).await {
                Ok(Ok(stamp)) => {
                    let vs10: [u8; 10] = stamp
                        .as_ref()
                        .try_into()
                        .expect("committed versionstamp must contain 10 bytes");
                    Ok(CommitOutcome::Committed(StampedWrite::Committed {
                        value,
                        commit: CommitVersion::from_vs10(&vs10),
                    }))
                }
                // Treat a missing or timed-out stamp after commit as an unknown commit outcome.
                Ok(Err(_)) | Err(_) => Err(Error::Timeout),
            },
            Err(error) => Ok(CommitOutcome::Failed(error)),
        }
    }
}

/// Lifecycle hook invoked around an FDB commit attempt.
///
/// `on_before_commit` runs after size and budget checks immediately before `commit()`;
/// `on_not_committed` runs only when `!is_maybe_committed()`, before any `on_error()` backoff.
pub(crate) trait CommitHook<T> {
    fn on_before_commit(&mut self, value: &T);
    fn on_not_committed(&mut self);
}

struct NoopHook;

impl<T> CommitHook<T> for NoopHook {
    fn on_before_commit(&mut self, _value: &T) {}

    fn on_not_committed(&mut self) {}
}

struct WriteSpec {
    op: TxOp,
    policy: WritePolicy,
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

enum FdbNetworkState {
    Uninit,
    Failed,
    Running(FdbNetworkKey, NetworkAutoStop),
    Stopping(Option<NetworkAutoStop>),
    Stopped,
}

static NET: Mutex<FdbNetworkState> = Mutex::new(FdbNetworkState::Uninit);
static NET_STOP_CV: Condvar = Condvar::new();
static ACTIVE_HANDLES: AtomicUsize = AtomicUsize::new(0);
static DRAIN_HOOK_REGISTERED: AtomicBool = AtomicBool::new(false);

unsafe extern "C" {
    fn atexit(cb: extern "C" fn()) -> std::ffi::c_int;
}

extern "C" fn stop_network_at_exit() {
    stop_network(true);
}

fn stop_network(abort_if_busy: bool) {
    {
        let mut slot = NET.lock().expect("fdb network lock poisoned");
        match &*slot {
            FdbNetworkState::Uninit | FdbNetworkState::Failed | FdbNetworkState::Stopped => return,
            FdbNetworkState::Stopping(_) => {
                while matches!(&*slot, FdbNetworkState::Stopping(_)) {
                    slot = NET_STOP_CV.wait(slot).expect("fdb network lock poisoned");
                }
                return;
            }
            FdbNetworkState::Running(_, _) => {
                if ACTIVE_HANDLES.load(Ordering::Acquire) != 0 {
                    if abort_if_busy {
                        std::process::abort();
                    }
                    return;
                }
                let FdbNetworkState::Running(_, net) =
                    std::mem::replace(&mut *slot, FdbNetworkState::Stopped)
                else {
                    unreachable!();
                };
                *slot = FdbNetworkState::Stopping(Some(net));
            }
        }
    }

    let spawned = std::thread::Builder::new()
        .name("fdb-stop".into())
        .spawn(|| {
            let net = {
                let mut slot = NET.lock().expect("fdb network lock poisoned");
                match &mut *slot {
                    FdbNetworkState::Stopping(net) => net.take(),
                    _ => None,
                }
            };
            drop(net);
            let mut slot = NET.lock().expect("fdb network lock poisoned");
            *slot = FdbNetworkState::Stopped;
            NET_STOP_CV.notify_all();
        });

    match spawned {
        Ok(handle) => {
            if handle.join().is_err() {
                std::process::abort();
            }
        }
        Err(_) => std::process::abort(),
    }
}

/// Irreversibly stops and joins the process-wide FDB network singleton if all FDB handles
/// have been dropped; returns without stopping if handles remain live, and blocks until
/// completion if shutdown is already in progress.
pub fn shutdown() {
    stop_network(false);
}

fn release_handle() {
    if ACTIVE_HANDLES.fetch_sub(1, Ordering::AcqRel) == 1
        && !DRAIN_HOOK_REGISTERED.swap(true, Ordering::AcqRel)
        && unsafe { atexit(stop_network_at_exit) } != 0
    {
        std::process::abort();
    }
}

struct PoolReservation(bool);

impl PoolReservation {
    fn acquire() -> Self {
        ACTIVE_HANDLES.fetch_add(1, Ordering::AcqRel);
        Self(true)
    }

    fn into_pool(mut self, dbs: Vec<Database>) -> DbPool {
        assert!(!dbs.is_empty(), "fdb requires at least one database");
        self.0 = false;
        DbPool { dbs }
    }
}

impl Drop for PoolReservation {
    fn drop(&mut self) {
        if self.0 {
            ACTIVE_HANDLES.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

struct DbPool {
    dbs: Vec<Database>,
}

impl Drop for DbPool {
    fn drop(&mut self) {
        self.dbs.clear();
        release_handle();
    }
}

struct TrackedSlice(Option<FdbSlice>);

impl AsRef<[u8]> for TrackedSlice {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref().expect("tracked fdb slice alive").as_ref()
    }
}

impl Drop for TrackedSlice {
    fn drop(&mut self) {
        drop(self.0.take());
        release_handle();
    }
}

pub(crate) fn slice_into_bytes(slice: FdbSlice) -> Bytes {
    let prev = ACTIVE_HANDLES.fetch_add(1, Ordering::AcqRel);
    assert!(prev > 0, "fdb slice created without an active pool");
    Bytes::from_owner(TrackedSlice(Some(slice)))
}

/// Boots the process-wide FDB network singleton and opens `client_threads` database handles.
///
/// Tracks live database pools and zero-copy value slices so [`shutdown`] (or the `atexit`
/// fallback) stops and joins the FDB network threads before process teardown, aborting if
/// live handles remain at exit. When `client_threads > 1` or `external_client_library` is
/// set, the local client is disabled and `libfdb_c` is loaded as an external client with
/// `ClientThreadsPerVersion`.
pub(crate) fn start(config: &FdbConfig) -> Result<Fdb, Error> {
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
    let reservation = {
        let mut slot = NET.lock().expect("fdb network lock poisoned");
        match &*slot {
            FdbNetworkState::Running(active, _) => {
                if *active != desired {
                    return Err(Error::Config(
                        "fdb network already started with different options".into(),
                    ));
                }
            }
            FdbNetworkState::Failed => {
                return Err(Error::Internal(
                    "fdb network initialization previously failed".into(),
                ));
            }
            FdbNetworkState::Stopping(_) | FdbNetworkState::Stopped => {
                return Err(Error::Internal("fdb network already stopped".into()));
            }
            FdbNetworkState::Uninit => {
                *slot = FdbNetworkState::Failed;
                let mut builder = FdbApiBuilder::default().build()?;
                if let Some(tmp_dir) = config.client_tmp_dir.as_deref() {
                    builder =
                        builder.set_option(NetworkOption::ClientTmpDir(tmp_dir.to_string()))?;
                }
                if let Some(lib_path) = ext_lib {
                    builder = builder
                        .set_option(NetworkOption::DisableLocalClient)?
                        .set_option(NetworkOption::ExternalClientLibrary(lib_path))?
                        .set_option(NetworkOption::ClientThreadsPerVersion(
                            config.client_threads as i32,
                        ))?;
                }
                let net = unsafe { builder.boot()? };
                if unsafe { atexit(stop_network_at_exit) } != 0 {
                    std::process::abort();
                }
                *slot = FdbNetworkState::Running(desired, net);
            }
        }
        PoolReservation::acquire()
    };
    let mut databases = Vec::with_capacity(config.client_threads);
    for _ in 0..config.client_threads {
        databases.push(Database::new(Some(&config.cluster_file))?);
    }
    Ok(Fdb::new(reservation.into_pool(databases)))
}

/// Round-robin pool of FoundationDB [`Database`] handles with bounded retry execution.
#[derive(Clone)]
pub(crate) struct Fdb {
    pool: Arc<DbPool>,
    next: Arc<AtomicUsize>,
}

impl Fdb {
    fn new(pool: DbPool) -> Self {
        Self {
            pool: Arc::new(pool),
            next: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn pick_db(&self) -> &Database {
        if self.pool.dbs.len() == 1 {
            &self.pool.dbs[0]
        } else {
            let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.pool.dbs.len();
            &self.pool.dbs[idx]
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
        Ok((Tx::new(inner, op), guard, deadline))
    }

    /// Executes a read-only FDB transaction, retrying `is_retryable()` errors within `budget`.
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
        self.write_inner::<PlainMode, _, _, _, _>(
            WriteSpec { op, policy, budget },
            ctx,
            &mut hook,
            f,
        )
        .await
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

    /// Executes a versionstamped write transaction governed by `policy`, `budget`, and `hook`.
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
        self.write_inner::<StampedMode, _, _, _, _>(WriteSpec { op, policy, budget }, ctx, hook, f)
            .await
    }

    async fn write_inner<M, C, T, H, F>(
        &self,
        spec: WriteSpec,
        ctx: &C,
        hook: &mut H,
        mut f: F,
    ) -> Result<M::Output, Error>
    where
        M: WriteMode<T>,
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
                    return Ok(M::skipped(value));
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

            let track_size = guard.tracks_approx_size();
            let check_size = track_size || tx.estimated_bytes() > FDB_BATCH_TX_BYTES;
            if check_size {
                let Ok(approx) = timeout_at(deadline, tx.get_approximate_size()).await else {
                    guard.fail(&Error::Timeout);
                    return Err(Error::Timeout);
                };
                if let Ok(size) = approx {
                    if track_size {
                        guard.record_approx_size(size);
                    }
                    if size > FDB_MAX_TX_BYTES {
                        guard.fail(&Error::RequestTooLarge);
                        return Err(Error::RequestTooLarge);
                    }
                }
            }
            check_budget(deadline, &mut guard)?;

            hook.on_before_commit(&value);
            let commit_outcome = match M::commit(tx, spec.op, deadline, value).await {
                Ok(outcome) => outcome,
                Err(err) => {
                    guard.fail(&err);
                    return Err(err);
                }
            };

            match commit_outcome {
                CommitOutcome::Committed(out) => {
                    guard.ok();
                    return Ok(out);
                }
                CommitOutcome::Failed(error) => {
                    // Release inflight state before retry backoff so backoff does not stall publishing.
                    if !error.is_maybe_committed() {
                        hook.on_not_committed();
                    }
                    let can_retry = match spec.policy {
                        WritePolicy::AtMostOnce => error.is_retryable_not_committed(),
                        WritePolicy::ReplaySafe => error.is_retryable(),
                    };
                    if !can_retry {
                        // Never call `on_error()` on `AtMostOnce` unknown commits; leave the hook dirty.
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
        let values =
            try_join_all(self.pool.dbs.iter().map(Database::get_main_thread_busyness)).await?;
        Ok(values.into_iter().fold(0.0_f64, f64::max))
    }

    pub(crate) async fn health_check(&self) -> Result<(), FdbError> {
        try_join_all(self.pool.dbs.iter().map(Database::perform_no_op)).await?;
        Ok(())
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Fdb {
    pub(crate) fn tx(&self, op: TxOp) -> Result<Tx, FdbError> {
        let inner = self.create_instrumented_trx(TransactionMetrics::new())?;
        Ok(Tx::new(inner, op))
    }
}

#[cfg(test)]
#[path = "../tests/unit/fdb.rs"]
mod tests;
