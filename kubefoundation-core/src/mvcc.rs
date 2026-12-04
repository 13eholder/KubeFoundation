mod cache;
mod change;
mod compact;
mod counter;
mod kv;
mod lease;
mod page_cache;
mod range;
mod status;
mod value;
mod write;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use cache::{CommitHint, MvccCache};
pub(crate) use compact::ReclaimStep;
pub(crate) use lease::{ExpiredLease, ExpiredLeases, RevokeStep};
use page_cache::PageCountCache;
pub(crate) use status::StorageStatus;
use value::{SpeculativeValue, read_value};

use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::commit::CommitTracker;
use crate::config::MvccConfig;
use crate::election::LeaderFence;
use crate::fdb::{Tx, TxBudget};
use crate::layout::{KeyValueMeta, Layout, Meta, decode_i64};
use crate::metrics::{TxOp, record_commit_hint_prefetch};

const BG_SCAN_CONCURRENCY: usize = 8;
pub(super) const SCAN_TX_DURATION: Duration = Duration::from_secs(2);
pub(super) const SCAN_TX_ROUNDS: usize = 16;

struct PendingSpeculative<'a, F> {
    hint: CommitHint,
    ready: Option<Result<SpeculativeValue, Error>>,
    fut: Pin<&'a mut Option<F>>,
}

impl<F> Drop for PendingSpeculative<'_, F> {
    fn drop(&mut self) {
        self.fut.set(None);
    }
}

impl<F> PendingSpeculative<'_, F>
where
    F: Future<Output = Result<SpeculativeValue, Error>>,
{
    fn hint(&self) -> CommitHint {
        self.hint
    }

    fn discard(mut self, label: &'static str) {
        self.fut.set(None);
        record_commit_hint_prefetch(label);
    }

    async fn finish(mut self) -> Result<SpeculativeValue, Error> {
        if let Some(res) = self.ready.take() {
            self.fut.set(None);
            return res;
        }
        let res = self
            .fut
            .as_mut()
            .as_pin_mut()
            .expect("pending speculative future")
            .await;
        self.fut.set(None);
        res
    }
}

async fn drive_with_speculative<'a, A, T, F>(
    auth: A,
    hint: Option<CommitHint>,
    mut spec_slot: Pin<&'a mut Option<F>>,
) -> Result<(T, Option<PendingSpeculative<'a, F>>), Error>
where
    A: Future<Output = Result<T, Error>>,
    F: Future<Output = Result<SpeculativeValue, Error>>,
{
    let Some(hint) = hint else {
        return Ok((auth.await?, None));
    };
    let mut auth = std::pin::pin!(auth);
    let mut spec_ready = None;
    let auth_val = futures::future::poll_fn(|cx| {
        if let Some(fut) = spec_slot.as_mut().as_pin_mut()
            && let Poll::Ready(res) = fut.poll(cx)
        {
            spec_ready = Some(res);
            spec_slot.set(None);
        }
        auth.as_mut().poll(cx)
    })
    .await;
    match auth_val {
        Ok(val) => Ok((
            val,
            Some(PendingSpeculative {
                hint,
                ready: spec_ready,
                fut: spec_slot,
            }),
        )),
        Err(err) => {
            spec_slot.set(None);
            Err(err)
        }
    }
}

pub(crate) struct Mvcc {
    fence: Arc<LeaderFence>,
    cluster: ClusterDb,
    config: MvccConfig,
    commit_tracker: Arc<CommitTracker>,
    compact_rev: AtomicI64,
    page_counts: Mutex<PageCountCache>,
    cache: MvccCache,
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
            page_counts: Mutex::new(PageCountCache::new()),
            cache: MvccCache::new(config.commit_cache_entries, config.value_cache_entries),
        }
    }

    pub(crate) fn cached_compact_revision(&self) -> i64 {
        self.compact_rev.load(Ordering::Acquire)
    }

    pub(super) fn advance_compact_revision(&self, revision: i64) {
        self.compact_rev.fetch_max(revision, Ordering::AcqRel);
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

    async fn resolve_live_value<F>(
        &self,
        tx: &Tx,
        key: &Bytes,
        meta: &KeyValueMeta,
        speculative: Option<PendingSpeculative<'_, F>>,
    ) -> Result<Bytes, Error>
    where
        F: Future<Output = Result<SpeculativeValue, Error>>,
    {
        if meta.raw_len == 0 && meta.chunks == 0 {
            if let Some(spec) = speculative {
                spec.discard("miss");
            }
            self.cache.record_commit_hint(
                key,
                CommitHint {
                    commit: meta.commit,
                    chunks: 0,
                },
            );
            return Ok(Bytes::new());
        }
        if let Some(spec) = speculative {
            if spec.hint().commit == meta.commit && spec.hint().chunks == meta.chunks {
                record_commit_hint_prefetch("hit");
                let spec = spec.finish().await?;
                if spec.raw_len != meta.raw_len || spec.value.len() != meta.raw_len as usize {
                    return Err(Error::data_loss("mismatched value header", key));
                }
                return Ok(spec.value);
            }
            spec.discard("miss");
        }
        if let Some(cached) = self
            .cache
            .lookup_value(key, meta.commit, meta.raw_len, meta.chunks)
        {
            self.cache.record_commit_hint(
                key,
                CommitHint {
                    commit: meta.commit,
                    chunks: meta.chunks,
                },
            );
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
        self.cache.record_commit_hint(
            key,
            CommitHint {
                commit: meta.commit,
                chunks: meta.chunks,
            },
        );
        Ok(value)
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(crate) fn commit_tracker(&self) -> &Arc<CommitTracker> {
        &self.commit_tracker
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
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;
