mod cache;
mod change;
mod compact;
mod counter;
mod kv;
mod lease;
mod page_cache;
mod range;
mod value;
mod write;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use cache::{CachePrefetch, CacheWritePolicy, CommitHint, MvccCache};
pub(crate) use change::ChangeCursor;
use change::ChangeLogCache;
pub(crate) use compact::ReclaimStep;
pub(crate) use lease::{ExpiredLease, ExpiredLeases, RevokeStep};
use page_cache::PageCountCache;
use value::{LivePrefetch, Speculation, kv_from_meta, read_historical, read_value};
#[cfg(test)]
pub(crate) use write::estimate_put_tx_bytes;
pub(crate) use write::exceeds_put_budget;

use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::command::KeyValue;
use crate::commit::CommitTracker;
use crate::config::MvccConfig;
use crate::election::LeaderFence;
use crate::fdb::{Tx, TxBudget};
#[cfg(test)]
pub(crate) use crate::layout::MAX_KEY_BYTES;
use crate::layout::{CHUNK_SIZE, KeyValueMeta, LatestRecord, Layout, Meta, decode_i64};
pub(crate) use crate::layout::{check_bound_len, check_key_len};
use crate::metrics::{TxOp, record_storage_status, record_value_cache_lookup};

const SCAN_WINDOW: Duration = Duration::from_secs(2);
const BG_SCAN_CONCURRENCY: usize = 8;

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

pub(crate) struct Mvcc {
    fence: Arc<LeaderFence>,
    cluster: ClusterDb,
    config: MvccConfig,
    commit_tracker: Arc<CommitTracker>,
    compact_rev: AtomicI64,
    page_counts: PageCountCache,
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
            page_counts: PageCountCache::new(),
            cache: MvccCache::new(config.commit_cache_entries, config.value_cache_bytes),
            change_log: ChangeLogCache::new(),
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
        self.compact_rev.fetch_max(revision, Ordering::AcqRel);
        self.change_log.evict_compacted(revision);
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
        if meta.raw_len == 0 && meta.chunks == 0 {
            if let Some(LivePrefetch::Speculate(spec)) = prefetch {
                spec.miss();
            }
            self.cache.record_live_read(key, meta, Bytes::new(), policy);
            return Ok(Bytes::new());
        }
        let check_value_cache = match prefetch {
            Some(LivePrefetch::Cached { commit, value }) => {
                let valid_shape = meta.chunks > 0
                    && meta.raw_len > 0
                    && (meta.chunks as usize) == (meta.raw_len as usize).div_ceil(CHUNK_SIZE);
                if valid_shape {
                    if commit == meta.commit && value.len() == meta.raw_len as usize {
                        record_value_cache_lookup(true);
                        if policy != CacheWritePolicy::NoWrite {
                            self.cache
                                .record_commit_hint(key, CommitHint::from_meta(meta));
                        }
                        return Ok(value);
                    }
                    if commit < meta.commit
                        || (commit == meta.commit && value.len() != meta.raw_len as usize)
                    {
                        self.cache.evict_stale_value(key, commit);
                    }
                    record_value_cache_lookup(false);
                }
                false
            }
            Some(LivePrefetch::Speculate(spec)) => {
                if spec.matches(meta) {
                    let spec = spec.finish().await?;
                    if spec.raw_len != meta.raw_len || spec.value.len() != meta.raw_len as usize {
                        return Err(Error::data_loss("mismatched value header", key));
                    }
                    self.cache
                        .record_live_read(key, meta, spec.value.clone(), policy);
                    return Ok(spec.value);
                }
                spec.miss();
                true
            }
            None => true,
        };
        if check_value_cache
            && let Some(cached) =
                self.cache
                    .lookup_value(key, meta.commit, meta.raw_len, meta.chunks)
        {
            if policy != CacheWritePolicy::NoWrite {
                self.cache
                    .record_commit_hint(key, CommitHint::from_meta(meta));
            }
            return Ok(cached);
        }
        let value = read_value(
            tx,
            &self.cluster.layout,
            key,
            meta.commit,
            meta.raw_len as usize,
            meta.chunks as usize,
        )
        .await?;
        self.cache
            .record_live_read(key, meta, value.clone(), policy);
        Ok(value)
    }

    async fn live_kv(
        &self,
        tx: &Tx,
        key: &Bytes,
        latest: &LatestRecord,
        prefetch: Option<LivePrefetch<'_>>,
        policy: CacheWritePolicy,
    ) -> Result<KeyValue, Error> {
        let mod_rev = self.cluster.codec.to_revision(latest.mod_commit);
        let meta = latest
            .view(mod_rev)
            .ok_or_else(|| Error::data_loss("live record without view", key))?;
        let value = self.live_value(tx, key, &meta, prefetch, policy).await?;
        Ok(kv_from_meta(key, &meta, value))
    }

    async fn resolve_row(
        &self,
        tx: &Tx,
        key: &Bytes,
        latest: &LatestRecord,
        read_revision: i64,
        policy: CacheWritePolicy,
        prefetch: Option<LivePrefetch<'_>>,
    ) -> Result<Option<KeyValue>, Error> {
        if latest.is_tombstone() {
            self.cache.evict_up_to(key, latest.mod_commit);
        }
        let latest_rev = self.cluster.codec.to_revision(latest.mod_commit);
        if latest_rev > read_revision {
            return read_historical(
                tx,
                &self.cluster.layout,
                self.cluster.codec,
                key,
                read_revision,
                true,
            )
            .await;
        }
        if latest.is_tombstone() {
            return Ok(None);
        }
        self.live_kv(tx, key, latest, prefetch, policy)
            .await
            .map(Some)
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
