// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Pure MVCC storage engine over FoundationDB.
//!
//! Implements linearizable point/count/list/page reads, single-key CAS writes, two-tier
//! leader-local caching, `/registry/` prefix counters, change-log hydration, lease
//! persistence and revocation, and physical compaction reclamation.

mod cache;
mod change;
mod change_log;
mod compact;
mod counter;
mod kv;
mod lease;
mod range;
mod value;
mod watch_head;
mod write;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use cache::{CachePrefetch, CacheWritePolicy, MvccCache};
pub(crate) use change::ChangeCursor;
use change_log::ChangeLogCache;
pub(crate) use compact::ReclaimStep;
pub(crate) use lease::{ExpiredLease, ExpiredLeases, RevokeStep};
use quick_cache::sync::Cache;
use value::{LivePrefetch, Speculation, kv_from_meta, read_value};
use write::PreviousValue;

use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::commit::CommitTracker;
use crate::config::MvccConfig;
use crate::election::LeaderFence;
use crate::fdb::{Tx, TxBudget, TxOp};
#[cfg(test)]
pub(crate) use crate::layout::MAX_KEY_BYTES;
pub(crate) use crate::layout::check_bound_len;
use crate::layout::{KeyValueMeta, Layout, Meta, decode_i64};
use crate::metrics::record_storage_status;

// Soft per-transaction scan window kept well below FDB's 5s `transaction_too_old` limit.
const SCAN_WINDOW: Duration = Duration::from_secs(2);
const BG_SCAN_CONCURRENCY: usize = 8;
const PAGE_COUNT_CACHE_CAPACITY: usize = 1024;

/// Side-channel future polled alongside a primary future to overlap FDB prefetch round-trips.
pub(super) struct AuxFuture<'a, T> {
    fut: Option<Pin<Box<dyn Future<Output = T> + Send + 'a>>>,
    ready: Option<T>,
}

impl<'a, T> AuxFuture<'a, T> {
    pub(super) fn new(fut: impl Future<Output = T> + Send + 'a) -> Self {
        Self {
            fut: Some(Box::pin(fut)),
            ready: None,
        }
    }

    fn poll_side(&mut self, cx: &mut Context<'_>) {
        if let Some(fut) = self.fut.as_mut()
            && let Poll::Ready(val) = fut.as_mut().poll(cx)
        {
            self.ready = Some(val);
            self.fut = None;
        }
    }

    pub(super) fn take_ready(&mut self) -> Option<T> {
        self.ready.take()
    }

    pub(super) async fn finish(&mut self) -> T {
        if let Some(val) = self.ready.take() {
            return val;
        }
        self.fut.take().expect("pending aux future").await
    }
}

pub(super) async fn race_aux<M, A>(
    main: impl Future<Output = M>,
    aux: Option<&mut AuxFuture<'_, A>>,
) -> M {
    let Some(aux) = aux else {
        return main.await;
    };
    let mut main = std::pin::pin!(main);
    std::future::poll_fn(|cx| {
        aux.poll_side(cx);
        main.as_mut().poll(cx)
    })
    .await
}

/// Single-leader MVCC storage handle fenced by [`LeaderFence`] with leader-local caches.
pub(crate) struct Mvcc {
    fence: Arc<LeaderFence>,
    cluster: ClusterDb,
    config: MvccConfig,
    commit_tracker: Arc<CommitTracker>,
    compact_rev: AtomicI64,
    page_counts: Cache<range::PageCountKey, i64>,
    cache: MvccCache,
    change_log: ChangeLogCache,
}

impl Mvcc {
    pub(crate) async fn read_head(cluster: &ClusterDb) -> Result<(i64, i64), Error> {
        let (rv, compact) = cluster
            .db
            .read(
                TxOp::WatchHead,
                TxBudget::Op,
                &cluster.layout,
                |tx, layout| {
                    Box::pin(async move {
                        futures::try_join!(
                            async { tx.get_read_version().await.map_err(Error::from) },
                            read_meta(tx, layout, Meta::CompactRevision, true),
                        )
                    })
                },
            )
            .await?;
        Ok((cluster.codec.max_revision(rv), compact))
    }

    pub(crate) fn open_leader(
        cluster: ClusterDb,
        fence: Arc<LeaderFence>,
        config: MvccConfig,
        commit_tracker: Arc<CommitTracker>,
        compact: i64,
    ) -> Self {
        Self {
            fence,
            cluster,
            config,
            commit_tracker,
            compact_rev: AtomicI64::new(compact),
            page_counts: Cache::new(PAGE_COUNT_CACHE_CAPACITY),
            cache: MvccCache::new(config.commit_cache_entries, config.value_cache_bytes),
            change_log: ChangeLogCache::new(compact),
        }
    }

    pub(crate) fn cached_compact_revision(&self) -> i64 {
        self.compact_rev.load(Ordering::Acquire)
    }

    pub(crate) fn value_cache_bytes(&self) -> u64 {
        self.cache.value_cache_bytes()
    }

    pub(crate) fn change_log_bytes(&self) -> usize {
        self.change_log.total_bytes()
    }

    pub(super) fn advance_compact_revision(&self, revision: i64) {
        if revision > self.cached_compact_revision()
            && revision > self.compact_rev.fetch_max(revision, Ordering::AcqRel)
        {
            self.change_log.evict_compacted(revision);
        }
    }

    pub(super) async fn refresh_compact_revision(
        &self,
        tx: &Tx,
        snapshot: bool,
    ) -> Result<i64, Error> {
        let compact = read_meta(tx, &self.cluster.layout, Meta::CompactRevision, snapshot).await?;
        self.advance_compact_revision(compact);
        Ok(compact)
    }

    pub(crate) async fn fence_leader(&self, tx: &Tx) -> Result<(), Error> {
        self.fence.check(tx, &self.cluster.layout).await
    }

    pub(crate) async fn fence_read(&self, tx: &Tx) -> Result<(), Error> {
        self.fence.check_read(tx, &self.cluster.layout).await
    }

    pub(crate) async fn status(&self) -> Result<(i64, i64), Error> {
        let (begin, end) = self.cluster.layout.cluster_range();
        let (revision, size) = self
            .cluster
            .db
            .read(
                TxOp::StorageStatus,
                TxBudget::Op,
                &(self, begin.as_slice(), end.as_slice()),
                |tx, &(mvcc, begin, end)| {
                    Box::pin(async move {
                        let ((), rv, size) = futures::try_join!(
                            mvcc.fence_read(tx),
                            async { tx.get_read_version().await.map_err(Error::from) },
                            async {
                                tx.get_estimated_range_size_bytes(begin, end)
                                    .await
                                    .map_err(Error::from)
                            },
                        )?;
                        Ok((mvcc.cluster.codec.max_revision(rv), size))
                    })
                },
            )
            .await?;
        record_storage_status(revision, size);
        Ok((revision, size))
    }

    fn prefetch_live<'a>(&'a self, tx: &'a Tx, key: &'a Bytes) -> Option<LivePrefetch<'a>> {
        match self.cache.prefetch(key)? {
            CachePrefetch::Value { commit, value } => Some(LivePrefetch::Cached { commit, value }),
            CachePrefetch::Speculate(hint) => Some(LivePrefetch::Speculate(Speculation::start(
                tx,
                &self.cluster.layout,
                key,
                hint,
            ))),
        }
    }

    async fn live_value(
        &self,
        tx: &Tx,
        key: &Bytes,
        meta: &KeyValueMeta,
        prefetch: Option<LivePrefetch<'_>>,
        policy: CacheWritePolicy,
    ) -> Result<Bytes, Error> {
        let held = match prefetch {
            Some(LivePrefetch::Cached { commit, value }) => Some((commit, value)),
            Some(LivePrefetch::Speculate(spec)) if spec.matches(meta) => {
                let value = spec.finish().await?;
                self.cache.record_live_read(key, meta, &value, policy);
                return Ok(value);
            }
            Some(LivePrefetch::Speculate(spec)) => {
                spec.miss();
                None
            }
            None => None,
        };
        if let Some(value) = self.cache.cached_live_value(key, meta, policy, held) {
            return Ok(value);
        }
        self.load_live_value(tx, key, meta, policy).await
    }

    async fn load_live_value(
        &self,
        tx: &Tx,
        key: &Bytes,
        meta: &KeyValueMeta,
        policy: CacheWritePolicy,
    ) -> Result<Bytes, Error> {
        let value = read_value(
            tx,
            &self.cluster.layout,
            key,
            meta.commit,
            meta.raw_len as usize,
        )
        .await?;
        self.cache.record_live_read(key, meta, &value, policy);
        Ok(value)
    }

    async fn previous_value(
        &self,
        tx: &Tx,
        key: &Bytes,
        meta: &KeyValueMeta,
        prefetch: Option<LivePrefetch<'_>>,
    ) -> Result<PreviousValue, Error> {
        let value = self
            .live_value(tx, key, meta, prefetch, CacheWritePolicy::EvictOnly)
            .await?;
        Ok(PreviousValue {
            commit: meta.commit,
            kv: kv_from_meta(key, meta, value),
        })
    }
}

async fn read_meta(tx: &Tx, layout: &Layout, name: Meta, snapshot: bool) -> Result<i64, Error> {
    let key = name.name().as_bytes();
    let raw = tx
        .get(&layout.pack_meta_key(name), snapshot)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), key))?;
    decode_i64(&raw, key)
}

#[cfg(test)]
#[path = "../tests/unit/cache.rs"]
mod cache_tests;

#[cfg(test)]
#[path = "../tests/unit/range.rs"]
mod range_tests;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/storage/fdb.rs"]
mod storage_tests;
