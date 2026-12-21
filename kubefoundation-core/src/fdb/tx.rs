// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::future::Future;
use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};

use foundationdb::future::{FdbKeys, FdbSlice, FdbValues};
use foundationdb::options::{ConflictRangeType, MutationType, TransactionOption};
use foundationdb::{
    FdbError, RangeOption, Transaction, TransactionCommitError, TransactionCommitted,
    TransactionMetrics,
};
use tokio::time::Instant;

use super::error::outcome_from_error;
use crate::Error;
use crate::metrics::{TxCounters, TxOutcome, record_cmd, record_fdb_grv, record_tx_finish};
use crate::util::continue_key;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxOp {
    Range,
    RangeCounter,
    TxnCas,
    LeaseGrant,
    Compact,
    CompactRevision,
    CompactReclaim,
    WatchHead,
    WatchBarrier,
    WatchSync,
    WatchRecover,
    LeaseFindExpired,
    LeaseRevoke,
    StorageStatus,
    ClusterMeta,
    ElectionObserve,
    ElectionCampaign,
    ElectionRenew,
    ElectionStepDown,
}

impl TxOp {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            TxOp::Range => "range",
            TxOp::RangeCounter => "range_counter",
            TxOp::TxnCas => "txn_cas",
            TxOp::LeaseGrant => "lease_grant",
            TxOp::Compact => "compact",
            TxOp::CompactRevision => "compact_revision",
            TxOp::CompactReclaim => "compact_reclaim",
            TxOp::WatchHead => "watch_head",
            TxOp::WatchBarrier => "watch_barrier",
            TxOp::WatchSync => "watch_sync",
            TxOp::WatchRecover => "watch_recover",
            TxOp::LeaseFindExpired => "lease_find_expired",
            TxOp::LeaseRevoke => "lease_revoke",
            TxOp::StorageStatus => "storage_status",
            TxOp::ClusterMeta => "cluster_meta",
            TxOp::ElectionObserve => "election_observe",
            TxOp::ElectionCampaign => "election_campaign",
            TxOp::ElectionRenew => "election_renew",
            TxOp::ElectionStepDown => "election_step_down",
        }
    }

    pub(super) fn tracks_approx_size(self) -> bool {
        matches!(
            self,
            TxOp::TxnCas
                | TxOp::LeaseGrant
                | TxOp::Compact
                | TxOp::CompactReclaim
                | TxOp::LeaseRevoke
        )
    }
}

pub(super) struct TxGuard {
    op: TxOp,
    metrics: TransactionMetrics,
    started: Instant,
    attempts: u32,
    approx_size_bytes: Option<i64>,
    outcome: Option<TxOutcome>,
}

impl TxGuard {
    pub(super) fn new(op: TxOp) -> Self {
        Self {
            op,
            metrics: TransactionMetrics::new(),
            started: Instant::now(),
            attempts: 1,
            approx_size_bytes: None,
            outcome: None,
        }
    }

    pub(super) fn op(&self) -> TxOp {
        self.op
    }

    pub(super) fn metrics(&self) -> TransactionMetrics {
        self.metrics.clone()
    }

    pub(super) fn attempts(&self) -> u32 {
        self.attempts
    }

    pub(super) fn inc_attempt(&mut self) {
        self.attempts += 1;
    }

    pub(super) fn tracks_approx_size(&self) -> bool {
        self.op.tracks_approx_size()
    }

    pub(super) fn record_approx_size(&mut self, size: i64) {
        self.approx_size_bytes = Some(self.approx_size_bytes.map_or(size, |prev| prev.max(size)));
    }

    pub(super) fn ok(&mut self) {
        self.outcome = Some(TxOutcome::Ok);
    }

    pub(super) fn fail(&mut self, error: &Error) {
        self.outcome = Some(outcome_from_error(error));
    }
}

impl Drop for TxGuard {
    fn drop(&mut self) {
        // Dropping before `ok()`/`fail()` means the caller future was cancelled mid-flight.
        let outcome = self.outcome.unwrap_or(TxOutcome::Cancelled);
        let report = self.metrics.get_metrics_data();
        let total = &report.total;
        let counters = TxCounters {
            bytes_read: total.bytes_read,
            bytes_written: total.bytes_written,
            keys_values_fetched: total.keys_values_fetched,
            call_get: total.call_get,
            call_set: total.call_set,
            call_clear: total.call_clear,
            call_clear_range: total.call_clear_range,
            call_atomic_op: total.call_atomic_op,
        };
        record_tx_finish(
            self.op.as_str(),
            outcome,
            self.started.elapsed(),
            self.attempts,
            &counters,
            self.approx_size_bytes,
        );
    }
}

/// Sets [`TransactionOption::Timeout`] once at transaction creation (preserved across `on_error()`).
pub(super) fn apply_tx_timeout(tx: &Transaction, deadline: Instant) -> Result<(), Error> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Error::Timeout);
    }
    let ms = i32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
    tx.set_option(TransactionOption::Timeout(ms))
        .map_err(Error::from)
}

const TX_ENTRY_OVERHEAD: usize = 32;

/// Instrumented FDB transaction wrapper enforcing ownership consumption and batch byte estimation.
///
/// Single-key write ops skip `estimated_bytes` tracking because they always query FDB's
/// `get_approximate_size()` directly before commit.
pub(crate) struct Tx {
    inner: Transaction,
    op: TxOp,
    estimated_bytes: AtomicUsize,
}

impl Tx {
    pub(super) fn new(inner: Transaction, op: TxOp) -> Self {
        Self {
            inner,
            op,
            estimated_bytes: AtomicUsize::new(0),
        }
    }

    fn cost_key_conflict(key_len: usize) -> usize {
        key_len
            .saturating_mul(2)
            .saturating_add(TX_ENTRY_OVERHEAD + 1)
    }

    pub(crate) fn cost_read_conflict(key_len: usize) -> usize {
        Self::cost_key_conflict(key_len)
    }

    pub(crate) fn cost_range_conflict(begin_len: usize, end_len: usize) -> usize {
        begin_len
            .saturating_add(end_len)
            .saturating_add(TX_ENTRY_OVERHEAD)
    }

    pub(crate) fn cost_set(key_len: usize, val_len: usize) -> usize {
        key_len
            .saturating_mul(3)
            .saturating_add(val_len)
            .saturating_add(TX_ENTRY_OVERHEAD * 2 + 1)
    }

    pub(crate) fn cost_clear(key_len: usize) -> usize {
        key_len
            .saturating_mul(4)
            .saturating_add(TX_ENTRY_OVERHEAD * 2 + 2)
    }

    pub(crate) fn cost_clear_range(begin_len: usize, end_len: usize) -> usize {
        begin_len
            .saturating_add(end_len)
            .saturating_mul(2)
            .saturating_add(TX_ENTRY_OVERHEAD * 2)
    }

    pub(crate) fn cost_atomic_op(key_len: usize, param_len: usize) -> usize {
        key_len
            .saturating_mul(3)
            .saturating_add(param_len)
            .saturating_add(TX_ENTRY_OVERHEAD * 2 + 1)
    }

    fn record_bytes(&self, bytes: usize) {
        if !matches!(self.op, TxOp::TxnCas | TxOp::LeaseGrant | TxOp::Compact) {
            self.estimated_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) fn estimated_bytes(&self) -> usize {
        self.estimated_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn set_option(&self, opt: TransactionOption) -> Result<(), FdbError> {
        self.inner.set_option(opt)
    }

    pub(crate) async fn get_read_version(&self) -> Result<i64, FdbError> {
        let started = Instant::now();
        let res = self.inner.get_read_version().await;
        record_fdb_grv(started.elapsed());
        res
    }

    pub(crate) fn get(
        &self,
        key: &[u8],
        snapshot: bool,
    ) -> impl Future<Output = Result<Option<FdbSlice>, FdbError>> + Send + Sync + Unpin + use<>
    {
        if !snapshot {
            self.record_bytes(Self::cost_read_conflict(key.len()));
        }
        self.inner.get(key, snapshot)
    }

    pub(crate) async fn get_range(
        &self,
        opt: &RangeOption<'_>,
        iteration: usize,
        snapshot: bool,
    ) -> Result<FdbValues, FdbError> {
        let begin_len = opt.begin.key().len();
        let end_len = opt.end.key().len();
        let pending = self.inner.get_range(opt, iteration, snapshot);
        record_cmd(self.op.as_str(), "get_range", 1);
        let rows = pending.await?;
        if !snapshot {
            let (actual_begin_len, actual_end_len) = if opt.reverse {
                let first_len = rows
                    .last()
                    .map_or(begin_len, |row| row.key().len())
                    .max(begin_len);
                (first_len, end_len)
            } else {
                let last_len = rows
                    .last()
                    .map_or(end_len, |row| row.key().len().saturating_add(1))
                    .max(end_len);
                (begin_len, last_len)
            };
            self.record_bytes(Self::cost_range_conflict(actual_begin_len, actual_end_len));
        }
        Ok(rows)
    }

    pub(crate) fn set(&self, key: &[u8], value: &[u8]) {
        self.record_bytes(Self::cost_set(key.len(), value.len()));
        self.inner.set(key, value);
    }

    pub(crate) fn clear(&self, key: &[u8]) {
        self.record_bytes(Self::cost_clear(key.len()));
        self.inner.clear(key);
    }

    pub(crate) fn clear_range(&self, begin: &[u8], end: &[u8]) {
        self.record_bytes(Self::cost_clear_range(begin.len(), end.len()));
        self.inner.clear_range(begin, end);
    }

    pub(crate) fn atomic_op(&self, key: &[u8], param: &[u8], op_type: MutationType) {
        self.record_bytes(Self::cost_atomic_op(key.len(), param.len()));
        self.inner.atomic_op(key, param, op_type);
    }

    pub(crate) fn watch(
        &self,
        key: &[u8],
    ) -> impl Future<Output = Result<(), FdbError>> + Send + Sync + Unpin + use<> {
        self.inner.watch(key)
    }

    pub(crate) fn get_range_split_points(
        &self,
        begin: &[u8],
        end: &[u8],
        chunk_size: i64,
    ) -> impl Future<Output = Result<FdbKeys, FdbError>> + Send + Sync + Unpin + use<> {
        self.inner.get_range_split_points(begin, end, chunk_size)
    }

    pub(crate) fn get_estimated_range_size_bytes(
        &self,
        begin: &[u8],
        end: &[u8],
    ) -> impl Future<Output = Result<i64, FdbError>> + Send + Sync + Unpin + use<> {
        self.inner.get_estimated_range_size_bytes(begin, end)
    }

    pub(super) fn get_approximate_size(
        &self,
    ) -> impl Future<Output = Result<i64, FdbError>> + Send + Sync + Unpin + use<> {
        self.inner.get_approximate_size()
    }

    pub(super) fn get_versionstamp(
        &self,
    ) -> impl Future<Output = Result<FdbSlice, FdbError>> + Send + Sync + Unpin + use<> {
        self.inner.get_versionstamp()
    }

    pub(crate) fn add_read_conflict(&self, key: &[u8]) -> Result<(), Error> {
        self.inner
            .add_conflict_range(key, &continue_key(key), ConflictRangeType::Read)
            .map_err(Error::from)?;
        self.record_bytes(Self::cost_key_conflict(key.len()));
        Ok(())
    }

    pub(crate) fn add_write_conflict(&self, key: &[u8]) -> Result<(), Error> {
        self.inner
            .add_conflict_range(key, &continue_key(key), ConflictRangeType::Write)
            .map_err(Error::from)?;
        self.record_bytes(Self::cost_key_conflict(key.len()));
        Ok(())
    }

    pub(crate) fn add_write_conflict_range(&self, begin: &[u8], end: &[u8]) -> Result<(), Error> {
        self.inner
            .add_conflict_range(begin, end, ConflictRangeType::Write)
            .map_err(Error::from)?;
        self.record_bytes(Self::cost_range_conflict(begin.len(), end.len()));
        Ok(())
    }

    pub(crate) async fn commit(self) -> Result<TxCommitted, TxCommitError> {
        self.inner
            .commit()
            .await
            .map(|inner| TxCommitted { _inner: inner })
            .map_err(|inner| TxCommitError { inner, op: self.op })
    }

    pub(crate) async fn on_error(self, err: FdbError) -> Result<Tx, FdbError> {
        self.inner
            .on_error(err)
            .await
            .map(|tx| Tx::new(tx, self.op))
    }
}

pub(crate) struct TxCommitted {
    _inner: TransactionCommitted,
}

impl fmt::Debug for TxCommitted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxCommitted").finish_non_exhaustive()
    }
}

pub(crate) struct TxCommitError {
    inner: TransactionCommitError,
    op: TxOp,
}

impl fmt::Debug for TxCommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.inner, f)
    }
}

impl Deref for TxCommitError {
    type Target = FdbError;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl TxCommitError {
    pub(crate) async fn on_error(self) -> Result<Tx, FdbError> {
        self.inner.on_error().await.map(|tx| Tx::new(tx, self.op))
    }

    pub(crate) fn into_error(self) -> Error {
        Error::from(FdbError::from(self.inner))
    }
}
