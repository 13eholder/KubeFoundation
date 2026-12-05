use std::future::Future;
use std::sync::Arc;
use std::task::Poll;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::{Instant, timeout_at};

use super::cache::CommitHint;
use super::counter::{counter_target, read_counter};
use super::page_cache::PageCountKey;
use super::value::{
    kv_from_meta, read_kv, read_value_speculative, read_version_value_with_max_chunk,
};
use super::{Mvcc, SCAN_TX_DURATION, drive_with_speculative};
use crate::Error;
use crate::command::{KeySpan, KeyValue, RangeQuery, RangeResult};
use crate::fdb::{FdbValues, RangeOption, StreamingMode, Tx, TxBudget};
use crate::layout::{KeyValueMeta, LatestRecord, Layout, ValueHeader};
use crate::metrics::{
    RangeScanMode, TxOp, record_page_count_lookup, record_range_get_range,
    record_range_historical_read, record_range_scan, record_range_split, record_range_tombstone,
};
use crate::rev::RevisionCodec;
use crate::util::continue_key;

const SPLIT_CHUNK_BYTES: i64 = 512 * 1024;
const SPLIT_CONCURRENCY: usize = 12;
const SPLIT_BATCH_QUEUE: usize = 4;
const EST_ROWS_PER_SPLIT: usize = 1500;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadSnapshot {
    read_revision: i64,
    header_revision: i64,
}

#[derive(Clone, Copy)]
enum SnapshotSource<'a> {
    Latest,
    LatestWithCounter(&'a [u8]),
    Historical(i64),
    Fixed(ReadSnapshot),
}

impl SnapshotSource<'_> {
    fn need_compact(self) -> bool {
        matches!(self, Self::Historical(_) | Self::Fixed(_))
    }

    fn fixed_revision(self) -> Option<i64> {
        match self {
            Self::Historical(rev) => Some(rev),
            Self::Fixed(snapshot) => Some(snapshot.read_revision),
            Self::Latest | Self::LatestWithCounter(_) => None,
        }
    }
}

fn span_source(revision: i64) -> SnapshotSource<'static> {
    if revision > 0 {
        SnapshotSource::Historical(revision)
    } else {
        SnapshotSource::Latest
    }
}

fn remaining_batch_cap(effective_limit: Option<i64>, collected: usize) -> Option<usize> {
    effective_limit
        .map(|cap| usize::try_from((cap - collected as i64).max(0)).unwrap_or(usize::MAX))
}

fn next_batch_cursor(begin: &[u8], batch: &FdbValues) -> Result<Option<Vec<u8>>, Error> {
    if batch.more() {
        let last = batch
            .last()
            .ok_or_else(|| Error::data_loss("empty scan batch with more", begin))?;
        Ok(Some(continue_key(last.key()).to_vec()))
    } else {
        Ok(None)
    }
}

fn resolve_read_revision(requested: i64, current: i64, compact: Option<i64>) -> Result<i64, Error> {
    if requested == 0 {
        return Ok(current);
    }
    if requested > current {
        return Err(Error::FutureRevision);
    }
    if let Some(compact) = compact
        && requested < compact
    {
        return Err(Error::Compacted);
    }
    Ok(requested)
}

pub(super) fn build_subranges(
    begin: &[u8],
    end: &[u8],
    raw_points: &[&[u8]],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    if begin >= end {
        return Vec::new();
    }
    let mut subranges = Vec::with_capacity(raw_points.len().max(1));
    let mut prev = begin;
    for &point in raw_points {
        if point > prev && point < end {
            subranges.push((prev.to_vec(), point.to_vec()));
            prev = point;
        }
    }
    subranges.push((prev.to_vec(), end.to_vec()));
    subranges
}

async fn split_subranges(
    tx: &Tx,
    bounds: (&[u8], &[u8]),
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
    let split_keys = tx
        .get_range_split_points(bounds.0, bounds.1, SPLIT_CHUNK_BYTES)
        .await?;
    let subranges = {
        let raw_points: Vec<&[u8]> = split_keys.iter().map(|k| k.key()).collect();
        build_subranges(bounds.0, bounds.1, &raw_points)
    };
    drop(split_keys);
    record_range_split(subranges.len());
    Ok(subranges)
}

pub(super) async fn drive_with_background<C, T, B>(consumer: C, background: B) -> Result<T, Error>
where
    C: Future<Output = Result<T, Error>>,
    B: Future<Output = ()>,
{
    let mut consumer = std::pin::pin!(consumer);
    let mut bg = std::pin::pin!(Some(background));
    futures::future::poll_fn(|cx| {
        if let Some(fut) = bg.as_mut().as_pin_mut()
            && fut.poll(cx).is_ready()
        {
            bg.set(None);
        }
        consumer.as_mut().poll(cx)
    })
    .await
}

pub(super) enum VisibleRecord {
    Meta(KeyValueMeta),
    Ready(KeyValue),
}

pub(super) enum BatchCandidate {
    Ready {
        index: usize,
        kv: KeyValue,
    },
    NeedValue {
        index: usize,
        key: Bytes,
        meta: KeyValueMeta,
    },
    NeedHistorical {
        index: usize,
        key: Bytes,
    },
    DecodeError(Error),
}

pub(super) enum SelectedRow {
    Ready(KeyValue),
    NeedValue {
        key: Bytes,
        meta: KeyValueMeta,
        is_latest: bool,
    },
}

pub(super) async fn select_batch_rows<F, Fut>(
    candidates: Vec<BatchCandidate>,
    cap: usize,
    fetch_value: bool,
    concurrency: usize,
    resolve_historical: F,
) -> Result<(Vec<SelectedRow>, Option<usize>), Error>
where
    F: FnMut(Bytes) -> Fut,
    Fut: Future<Output = Result<Option<VisibleRecord>, Error>>,
{
    if cap == 0 {
        return Ok((Vec::new(), None));
    }
    let has_historical = candidates
        .iter()
        .any(|candidate| matches!(candidate, BatchCandidate::NeedHistorical { .. }));
    if !has_historical {
        let mut selected = Vec::with_capacity(candidates.len().min(cap));
        let mut last_index = None;
        for candidate in candidates {
            if selected.len() == cap {
                break;
            }
            match candidate {
                BatchCandidate::Ready { index, kv } => {
                    selected.push(SelectedRow::Ready(kv));
                    last_index = Some(index);
                }
                BatchCandidate::NeedValue { index, key, meta } => {
                    selected.push(SelectedRow::NeedValue {
                        key,
                        meta,
                        is_latest: true,
                    });
                    last_index = Some(index);
                }
                BatchCandidate::DecodeError(err) => return Err(err),
                BatchCandidate::NeedHistorical { .. } => unreachable!(),
            }
        }
        return Ok((selected, last_index));
    }

    let historical_keys: Vec<Bytes> = candidates
        .iter()
        .filter_map(|candidate| match candidate {
            BatchCandidate::NeedHistorical { key, .. } => Some(key.clone()),
            _ => None,
        })
        .collect();
    let mut hist_stream = stream::iter(historical_keys)
        .map(resolve_historical)
        .buffered(concurrency);
    let mut selected = Vec::with_capacity(candidates.len().min(cap));
    let mut last_index = None;
    for candidate in candidates {
        if selected.len() == cap {
            break;
        }
        match candidate {
            BatchCandidate::Ready { index, kv } => {
                selected.push(SelectedRow::Ready(kv));
                last_index = Some(index);
            }
            BatchCandidate::NeedValue { index, key, meta } => {
                selected.push(SelectedRow::NeedValue {
                    key,
                    meta,
                    is_latest: true,
                });
                last_index = Some(index);
            }
            BatchCandidate::DecodeError(err) => return Err(err),
            BatchCandidate::NeedHistorical { index, key } => {
                let resolved = hist_stream
                    .next()
                    .await
                    .expect("historical stream matches NeedHistorical count")?;
                if let Some(visible) = resolved {
                    match visible {
                        VisibleRecord::Ready(kv) => selected.push(SelectedRow::Ready(kv)),
                        VisibleRecord::Meta(meta) => {
                            if !fetch_value {
                                selected.push(SelectedRow::Ready(kv_from_meta(
                                    &key,
                                    &meta,
                                    Bytes::new(),
                                )));
                            } else {
                                selected.push(SelectedRow::NeedValue {
                                    key,
                                    meta,
                                    is_latest: false,
                                });
                            }
                        }
                    }
                    last_index = Some(index);
                }
            }
        }
    }
    drop(hist_stream);
    Ok((selected, last_index))
}

async fn historical_visible_at(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    revision: i64,
    fetch_value: bool,
    eager_multichunk: bool,
) -> Result<Option<VisibleRecord>, Error> {
    record_range_historical_read();
    let (begin, _) = layout.value_range(key);
    let (_, end) = layout.value_version_range(key, codec.to_commit(revision));

    record_range_get_range();
    let rows = tx
        .get_range(
            &RangeOption {
                limit: Some(1),
                reverse: true,
                mode: StreamingMode::Exact,
                ..RangeOption::from((begin.as_slice(), end.as_slice()))
            },
            1,
            true,
        )
        .await?;
    let Some(row) = rows.iter().next() else {
        return Ok(None);
    };

    let (_, commit, chunk) = layout.unpack_value_key(row.key())?;
    if chunk < 0 {
        return Err(Error::data_loss("invalid value chunk index", key));
    }
    if chunk == 0 {
        let (header, payload) = ValueHeader::decode_chunk0(row.value(), key)?;
        let Some(meta) = header.view(commit, codec.to_revision(commit)) else {
            return Ok(None);
        };
        if meta.chunks > 1 {
            return Err(Error::data_loss("missing value chunk", key));
        }
        if !fetch_value {
            return Ok(Some(VisibleRecord::Meta(meta)));
        }
        if meta.chunks == 0 {
            return Ok(Some(VisibleRecord::Ready(kv_from_meta(
                key,
                &meta,
                Bytes::new(),
            ))));
        }
        let value = Bytes::copy_from_slice(payload);
        return Ok(Some(VisibleRecord::Ready(kv_from_meta(key, &meta, value))));
    }

    if eager_multichunk {
        let kv = read_version_value_with_max_chunk(tx, layout, codec, key, commit, chunk).await?;
        return Ok(Some(VisibleRecord::Ready(kv)));
    }

    let raw = tx
        .get(&layout.pack_value_key(key, commit, 0), true)
        .await?
        .ok_or_else(|| Error::data_loss("missing chunk0", key))?;
    let (header, _) = ValueHeader::decode_chunk0(&raw, key)?;
    let Some(meta) = header.view(commit, codec.to_revision(commit)) else {
        return Err(Error::data_loss("unexpected chunk for tombstone", key));
    };
    if (meta.chunks as i64) <= chunk {
        return Err(Error::data_loss("unexpected value chunk", key));
    }
    if (meta.chunks as i64) != chunk + 1 {
        return Err(Error::data_loss("missing value chunk", key));
    }
    Ok(Some(VisibleRecord::Meta(meta)))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum WindowStatus {
    Continue(Vec<u8>),
    ReachedLimit(Vec<u8>),
    Exhausted,
}

pub(super) fn batch_window_status<'a>(
    bounds: (&[u8], &[u8]),
    window_stop: &[u8],
    batch_len: usize,
    batch_more: bool,
    key_at: impl Fn(usize) -> &'a [u8],
    reached_limit_at: Option<usize>,
) -> Result<WindowStatus, Error> {
    if let Some(idx) = reached_limit_at {
        if idx + 1 < batch_len {
            Ok(WindowStatus::ReachedLimit(key_at(idx + 1).to_vec()))
        } else if batch_more {
            Ok(WindowStatus::ReachedLimit(
                continue_key(key_at(idx)).to_vec(),
            ))
        } else if bounds.1 < window_stop {
            Ok(WindowStatus::ReachedLimit(bounds.1.to_vec()))
        } else {
            Ok(WindowStatus::Exhausted)
        }
    } else if batch_more {
        if batch_len == 0 {
            return Err(Error::data_loss("empty scan batch with more", bounds.0));
        }
        Ok(WindowStatus::Continue(
            continue_key(key_at(batch_len - 1)).to_vec(),
        ))
    } else if bounds.1 < window_stop {
        Ok(WindowStatus::Continue(bounds.1.to_vec()))
    } else {
        Ok(WindowStatus::Exhausted)
    }
}

struct CollectWindow {
    snapshot: ReadSnapshot,
    counter: Option<i64>,
    kvs: Vec<KeyValue>,
    status: WindowStatus,
}

struct CollectWindowInput<'a> {
    bounds: (&'a [u8], &'a [u8]),
    snapshot: SnapshotSource<'a>,
    limit: Option<i64>,
    fetch_value: bool,
    deadline: Instant,
}

struct ScanCtx<'a> {
    tx: &'a Tx,
    io_sem: &'a Semaphore,
    read_revision: i64,
    window_stop: &'a [u8],
    fetch_value: bool,
}

pub(super) struct SubrangeBatch<B> {
    pub(super) begin: Vec<u8>,
    pub(super) batch: B,
    pub(super) permit: OwnedSemaphorePermit,
}

pub(super) type SubrangeReceiver<B> = (
    Vec<u8>,
    Vec<u8>,
    mpsc::Receiver<Result<SubrangeBatch<B>, Error>>,
);

pub(super) fn open_subrange_streams<B, F, Fut>(
    subranges: Vec<(Vec<u8>, Vec<u8>)>,
    prefetch_conc: usize,
    batch_queue: usize,
    deadline: Instant,
    fetch_batch: F,
) -> (Vec<SubrangeReceiver<B>>, impl Future<Output = ()>)
where
    F: Fn(Vec<u8>, Vec<u8>) -> Fut + Copy,
    Fut: Future<Output = Result<(B, Option<Vec<u8>>), Error>>,
{
    let batch_sem = Arc::new(Semaphore::new(prefetch_conc * batch_queue));
    let mut producer_inputs = Vec::with_capacity(subranges.len());
    let mut receivers = Vec::with_capacity(subranges.len());
    for (sub_begin, sub_end) in subranges {
        let (batch_tx, batch_rx) = mpsc::channel(batch_queue);
        receivers.push((sub_begin.clone(), sub_end.clone(), batch_rx));
        producer_inputs.push(((sub_begin, sub_end), batch_tx));
    }
    let producer = async move {
        stream::iter(producer_inputs)
            .for_each_concurrent(Some(prefetch_conc), |(sub, batch_tx)| {
                stream_subrange_batches(
                    sub,
                    deadline,
                    Arc::clone(&batch_sem),
                    batch_tx,
                    fetch_batch,
                )
            })
            .await;
    };
    (receivers, producer)
}

async fn stream_subrange_batches<B, F, Fut>(
    subrange: (Vec<u8>, Vec<u8>),
    deadline: Instant,
    batch_sem: Arc<Semaphore>,
    out: mpsc::Sender<Result<SubrangeBatch<B>, Error>>,
    fetch_batch: F,
) where
    F: Fn(Vec<u8>, Vec<u8>) -> Fut,
    Fut: Future<Output = Result<(B, Option<Vec<u8>>), Error>>,
{
    let (mut cur, sub_end) = subrange;
    loop {
        if Instant::now() >= deadline {
            return;
        }
        let Ok(Ok(tx_permit)) = timeout_at(deadline, out.reserve()).await else {
            return;
        };
        let Ok(Ok(batch_permit)) =
            timeout_at(deadline, Arc::clone(&batch_sem).acquire_owned()).await
        else {
            return;
        };
        let (batch, next_cur) =
            match timeout_at(deadline, fetch_batch(cur.clone(), sub_end.clone())).await {
                Ok(Ok(res)) => res,
                Ok(Err(err)) => {
                    drop(batch_permit);
                    tx_permit.send(Err(err));
                    return;
                }
                Err(_) => return,
            };
        match next_cur {
            Some(next) => {
                tx_permit.send(Ok(SubrangeBatch {
                    begin: cur,
                    batch,
                    permit: batch_permit,
                }));
                cur = next;
            }
            None => {
                tx_permit.send(Ok(SubrangeBatch {
                    begin: cur,
                    batch,
                    permit: batch_permit,
                }));
                out.closed().await;
                return;
            }
        }
    }
}

struct CollectBatch {
    values: Vec<KeyValue>,
    outcome: WindowStatus,
}

struct CollectResult {
    snapshot: ReadSnapshot,
    known_total: Option<i64>,
    kvs: Vec<KeyValue>,
    rest_cursor: Option<Vec<u8>>,
}

struct CountWindow {
    snapshot: ReadSnapshot,
    live_count: i64,
    next_cursor: Option<Vec<u8>>,
}

impl Mvcc {
    pub(crate) async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        if self.fence.is_lost() {
            return Err(Error::LeadershipLost);
        }
        match query {
            RangeQuery::Point { key, revision } => {
                let started = Instant::now();
                let res = self.range_point(&key, revision).await;
                if res.is_ok() {
                    record_range_scan(RangeScanMode::Point, started.elapsed());
                }
                res
            }
            RangeQuery::Count { span, revision } => self.range_count(&span, revision).await,
            RangeQuery::List {
                span,
                revision,
                keys_only,
            } => self.range_list(&span, revision, keys_only).await,
            RangeQuery::Page {
                span,
                revision,
                limit,
                keys_only,
            } => self.range_page(&span, revision, limit, keys_only).await,
        }
    }

    async fn range_point(&self, key: &Bytes, revision: i64) -> Result<RangeResult, Error> {
        if revision > 0 && revision < self.cached_compact_revision() {
            return Err(Error::Compacted);
        }
        self.cluster
            .db
            .read(
                TxOp::Range,
                TxBudget::Op,
                &(self, key, revision),
                |tx, &(mvcc, key, revision)| Box::pin(mvcc.read_point(tx, key, revision)),
            )
            .await
    }

    async fn read_point(&self, tx: &Tx, key: &Bytes, revision: i64) -> Result<RangeResult, Error> {
        let need_compact = revision > 0;
        let latest_key = self.cluster.layout.pack_latest_key(key);
        let hint = (revision == 0)
            .then(|| self.cache.speculative_hint(key))
            .flatten();
        let spec_slot = std::pin::pin!(hint.map(|h| {
            read_value_speculative(tx, &self.cluster.layout, key, h.commit, h.chunks)
        }));
        let ((rv, latest_raw, compact), speculative) = drive_with_speculative(
            async {
                futures::try_join!(
                    async { tx.get_read_version().await.map_err(Error::from) },
                    async { tx.get(&latest_key, true).await.map_err(Error::from) },
                    async {
                        if need_compact {
                            self.refresh_compact_revision(tx, true).await.map(Some)
                        } else {
                            Ok(None)
                        }
                    },
                )
            },
            hint,
            spec_slot,
        )
        .await?;
        let current = self.cluster.codec.max_revision(rv);
        let read_revision = resolve_read_revision(revision, current, compact)?;
        let kvs = match latest_raw {
            None => {
                if let Some(spec) = speculative {
                    spec.discard("discard");
                }
                self.cache
                    .evict_up_to(key, self.cluster.codec.to_commit(current));
                Vec::new()
            }
            Some(raw) => {
                let latest = LatestRecord::decode(&raw, key)?;
                let latest_rev = self.cluster.codec.to_revision(latest.mod_commit);
                if latest_rev <= read_revision {
                    if latest.is_tombstone() {
                        if let Some(spec) = speculative {
                            spec.discard("discard");
                        }
                        self.cache.evict_up_to(key, latest.mod_commit);
                        Vec::new()
                    } else {
                        let meta = latest
                            .view(latest_rev)
                            .ok_or_else(|| Error::data_loss("live record without view", key))?;
                        let value = self.resolve_live_value(tx, key, &meta, speculative).await?;
                        vec![kv_from_meta(key, &meta, value)]
                    }
                } else {
                    if let Some(spec) = speculative {
                        spec.discard("discard");
                    }
                    if latest.is_tombstone() {
                        self.cache.evict_up_to(key, latest.mod_commit);
                    }
                    match historical_visible_at(
                        tx,
                        &self.cluster.layout,
                        self.cluster.codec,
                        key,
                        read_revision,
                        true,
                        true,
                    )
                    .await?
                    {
                        None => Vec::new(),
                        Some(VisibleRecord::Ready(kv)) => vec![kv],
                        Some(VisibleRecord::Meta(meta)) => {
                            vec![read_kv(tx, &self.cluster.layout, key, &meta, true).await?]
                        }
                    }
                }
            }
        };
        Ok(RangeResult {
            count: i64::from(!kvs.is_empty()),
            kvs,
            more: false,
            revision: current,
        })
    }

    async fn range_count(&self, span: &KeySpan, revision: i64) -> Result<RangeResult, Error> {
        let started = Instant::now();
        if let Some(target) = counter_target(span, revision) {
            let res = self.range_fast_count(target).await;
            if res.is_ok() {
                record_range_scan(RangeScanMode::FastCount, started.elapsed());
            }
            return res;
        }
        let end = span.end();
        let (begin, stop) = self
            .cluster
            .layout
            .latest_range(span.start(), end.as_deref());
        let (snapshot, count) = self.count_range(begin, stop, span_source(revision)).await?;
        record_range_scan(RangeScanMode::Unbounded, started.elapsed());
        Ok(RangeResult {
            kvs: Vec::new(),
            more: false,
            count,
            revision: snapshot.header_revision,
        })
    }

    async fn range_fast_count(&self, target: &[u8]) -> Result<RangeResult, Error> {
        let (rv, count) = self
            .cluster
            .db
            .read(
                TxOp::RangeCounter,
                TxBudget::Op,
                &(&self.cluster.layout, target),
                |tx, &(layout, target)| {
                    Box::pin(async move {
                        futures::try_join!(
                            async { tx.get_read_version().await.map_err(Error::from) },
                            read_counter(tx, layout, target),
                        )
                    })
                },
            )
            .await?;

        Ok(RangeResult {
            kvs: Vec::new(),
            more: false,
            count,
            revision: self.cluster.codec.max_revision(rv),
        })
    }

    async fn range_list(
        &self,
        span: &KeySpan,
        revision: i64,
        keys_only: bool,
    ) -> Result<RangeResult, Error> {
        let started = Instant::now();
        let end = span.end();
        let (begin, stop) = self
            .cluster
            .layout
            .latest_range(span.start(), end.as_deref());
        let out = self
            .collect_range(begin, stop, span_source(revision), None, !keys_only)
            .await?;
        let count = out.kvs.len() as i64;
        record_range_scan(RangeScanMode::Unbounded, started.elapsed());
        Ok(RangeResult {
            kvs: out.kvs,
            more: false,
            count,
            revision: out.snapshot.header_revision,
        })
    }

    async fn range_page(
        &self,
        span: &KeySpan,
        revision: i64,
        limit: i64,
        keys_only: bool,
    ) -> Result<RangeResult, Error> {
        let started = Instant::now();
        if revision > 0 && revision < self.cached_compact_revision() {
            return Err(Error::Compacted);
        }
        let end = span.end();
        let (begin, stop) = self
            .cluster
            .layout
            .latest_range(span.start(), end.as_deref());

        let (source, cached_total) = if revision > 0 {
            let hit = self.lookup_page_count(span.start(), end.as_ref(), revision);
            (SnapshotSource::Historical(revision), hit)
        } else if let Some(target) = counter_target(span, 0) {
            (SnapshotSource::LatestWithCounter(target), None)
        } else {
            (SnapshotSource::Latest, None)
        };

        let cap = cached_total.map_or(limit, |total| limit.min(total));
        let out = self
            .collect_range(begin, stop.clone(), source, Some(cap), !keys_only)
            .await?;

        let known_total = cached_total.or(out.known_total);
        let mut did_tail_count = false;
        let count = match known_total {
            Some(total) => {
                if out.rest_cursor.is_none() && out.kvs.len() as i64 != total {
                    return Err(Error::data_loss("range counter mismatch", span.start()));
                }
                total
            }
            None => match out.rest_cursor {
                Some(next) => {
                    did_tail_count = true;
                    let (_, tail) = self
                        .count_range(next, stop, SnapshotSource::Fixed(out.snapshot))
                        .await?;
                    out.kvs.len() as i64 + tail
                }
                None => out.kvs.len() as i64,
            },
        };

        let more = count > out.kvs.len() as i64;
        if more && let Some(last) = out.kvs.last() {
            self.record_page_count(
                continue_key(&last.key),
                end,
                out.snapshot.read_revision,
                count - out.kvs.len() as i64,
            );
        }
        let mode = if did_tail_count {
            RangeScanMode::PageTail
        } else {
            RangeScanMode::Bounded
        };
        record_range_scan(mode, started.elapsed());
        Ok(RangeResult {
            kvs: out.kvs,
            more,
            count,
            revision: out.snapshot.header_revision,
        })
    }

    async fn collect_range(
        &self,
        mut cursor: Vec<u8>,
        stop: Vec<u8>,
        mut source: SnapshotSource<'_>,
        mut remaining: Option<i64>,
        fetch_value: bool,
    ) -> Result<CollectResult, Error> {
        if let Some(rev) = source.fixed_revision()
            && rev < self.cached_compact_revision()
        {
            return Err(Error::Compacted);
        }

        let mut known_total = None;
        let mut kvs = Vec::new();

        loop {
            if self.fence.is_lost() {
                return Err(Error::LeadershipLost);
            }
            let window = self
                .cluster
                .db
                .read(
                    TxOp::Range,
                    TxBudget::Op,
                    &(self, &cursor, &stop, source, remaining, fetch_value),
                    |tx, &(mvcc, cursor, stop, source, remaining, fetch_value)| {
                        Box::pin(mvcc.collect_tx_window(
                            tx,
                            CollectWindowInput {
                                bounds: (cursor.as_slice(), stop.as_slice()),
                                snapshot: source,
                                limit: remaining,
                                fetch_value,
                                deadline: Instant::now() + SCAN_TX_DURATION,
                            },
                        ))
                    },
                )
                .await?;

            let snapshot = window.snapshot;
            if let Some(total) = window.counter {
                known_total = Some(total);
                remaining = remaining.map(|cap| cap.min(total));
            }
            let taken = window.kvs.len() as i64;
            kvs.extend(window.kvs);
            if let Some(rem) = remaining.as_mut() {
                *rem = (*rem - taken).max(0);
            }

            match window.status {
                WindowStatus::Continue(next) => {
                    cursor = next;
                    source = SnapshotSource::Fixed(snapshot);
                }
                WindowStatus::ReachedLimit(next) => {
                    return Ok(CollectResult {
                        snapshot,
                        known_total,
                        kvs,
                        rest_cursor: Some(next),
                    });
                }
                WindowStatus::Exhausted => {
                    return Ok(CollectResult {
                        snapshot,
                        known_total,
                        kvs,
                        rest_cursor: None,
                    });
                }
            }
        }
    }

    async fn collect_tx_window(
        &self,
        tx: &Tx,
        input: CollectWindowInput<'_>,
    ) -> Result<CollectWindow, Error> {
        let deadline = input.deadline;
        if input.limit == Some(0) || input.bounds.0 >= input.bounds.1 {
            let (snapshot, counter) =
                timeout_at(deadline, self.open_empty_window(tx, input.snapshot))
                    .await
                    .map_err(|_| Error::Timeout)??;
            return Ok(CollectWindow {
                snapshot,
                counter,
                kvs: Vec::new(),
                status: WindowStatus::Exhausted,
            });
        }

        let (snapshot, counter, first_batch_opt) = timeout_at(
            deadline,
            self.open_first_batch(tx, input.bounds, input.snapshot),
        )
        .await
        .map_err(|_| Error::Timeout)??;

        let effective_limit = match (input.limit, counter) {
            (Some(cap), Some(total)) => Some(cap.min(total)),
            (Some(cap), None) => Some(cap),
            (None, Some(total)) => Some(total),
            (None, None) => None,
        };

        let Some(first_batch) = first_batch_opt.filter(|_| effective_limit != Some(0)) else {
            return Ok(CollectWindow {
                snapshot,
                counter,
                kvs: Vec::new(),
                status: WindowStatus::Exhausted,
            });
        };

        let io_sem = Semaphore::new(self.config.scan_concurrency);
        let ctx = ScanCtx {
            tx,
            io_sem: &io_sem,
            read_revision: snapshot.read_revision,
            window_stop: input.bounds.1,
            fetch_value: input.fetch_value,
        };

        let first_cap = remaining_batch_cap(effective_limit, 0);
        let first_page = timeout_at(
            deadline,
            self.materialize_batch(&ctx, input.bounds, &first_batch, first_cap),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        drop(first_batch);

        let mut local_kvs = first_page.values;
        let mut local_cursor = match first_page.outcome {
            WindowStatus::Continue(next) => next,
            status @ (WindowStatus::ReachedLimit(_) | WindowStatus::Exhausted) => {
                return Ok(CollectWindow {
                    snapshot,
                    counter,
                    kvs: local_kvs,
                    status,
                });
            }
        };

        if Instant::now() >= deadline {
            return Ok(CollectWindow {
                snapshot,
                counter,
                kvs: local_kvs,
                status: WindowStatus::Continue(local_cursor),
            });
        }

        if let Some(cap) = effective_limit {
            let max_probes = if cap <= (self.config.scan_batch / 2).max(1) as i64 {
                2usize
            } else {
                1usize
            };
            for _ in 0..max_probes {
                let rem =
                    remaining_batch_cap(Some(cap), local_kvs.len()).expect("bounded probe cap");
                if rem > self.config.scan_batch {
                    break;
                }
                let next_page = match timeout_at(
                    deadline,
                    self.fetch_and_materialize_batch(
                        &ctx,
                        (&local_cursor, input.bounds.1),
                        Some(rem),
                    ),
                )
                .await
                {
                    Ok(Ok(page)) => page,
                    Ok(Err(err)) => return Err(err),
                    Err(_) => {
                        return Ok(CollectWindow {
                            snapshot,
                            counter,
                            kvs: local_kvs,
                            status: WindowStatus::Continue(local_cursor),
                        });
                    }
                };
                local_kvs.extend(next_page.values);
                match next_page.outcome {
                    WindowStatus::Continue(next) => local_cursor = next,
                    status @ (WindowStatus::ReachedLimit(_) | WindowStatus::Exhausted) => {
                        return Ok(CollectWindow {
                            snapshot,
                            counter,
                            kvs: local_kvs,
                            status,
                        });
                    }
                }
                if Instant::now() >= deadline {
                    return Ok(CollectWindow {
                        snapshot,
                        counter,
                        kvs: local_kvs,
                        status: WindowStatus::Continue(local_cursor),
                    });
                }
            }
        }

        let subranges = match timeout_at(
            deadline,
            split_subranges(tx, (&local_cursor, input.bounds.1)),
        )
        .await
        {
            Ok(Ok(subranges)) => subranges,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return Ok(CollectWindow {
                    snapshot,
                    counter,
                    kvs: local_kvs,
                    status: WindowStatus::Continue(local_cursor),
                });
            }
        };

        if subranges.len() <= 1 {
            return self
                .collect_serial_tail(
                    &ctx,
                    snapshot,
                    counter,
                    local_kvs,
                    local_cursor,
                    effective_limit,
                    deadline,
                )
                .await;
        }

        let prefetch_conc = match remaining_batch_cap(effective_limit, local_kvs.len()) {
            None => SPLIT_CONCURRENCY,
            Some(rem) => rem.div_ceil(EST_ROWS_PER_SPLIT).clamp(2, SPLIT_CONCURRENCY),
        }
        .min(subranges.len());

        let (receivers, producer) = open_subrange_streams(
            subranges,
            prefetch_conc,
            SPLIT_BATCH_QUEUE,
            deadline,
            |cur, sub_end| async move {
                let batch = self.fetch_latest_only(tx, (&cur, &sub_end)).await?;
                let next = next_batch_cursor(&cur, &batch)?;
                Ok((batch, next))
            },
        );

        let consumer = async {
            for (sub_begin, sub_end, mut batch_rx) in receivers {
                let mut sub_cursor = sub_begin;
                let mut sub_completed = false;
                while let Some(item_res) = batch_rx.recv().await {
                    let SubrangeBatch {
                        begin: item_begin,
                        batch: item_batch,
                        permit: item_permit,
                    } = item_res?;
                    if Instant::now() >= deadline {
                        return Ok(CollectWindow {
                            snapshot,
                            counter,
                            kvs: local_kvs,
                            status: WindowStatus::Continue(item_begin),
                        });
                    }
                    let batch_more = item_batch.more();
                    let batch_limit = remaining_batch_cap(effective_limit, local_kvs.len());
                    let page = match timeout_at(
                        deadline,
                        self.materialize_batch(
                            &ctx,
                            (&item_begin, &sub_end),
                            &item_batch,
                            batch_limit,
                        ),
                    )
                    .await
                    {
                        Ok(Ok(page)) => page,
                        Ok(Err(err)) => return Err(err),
                        Err(_) => {
                            return Ok(CollectWindow {
                                snapshot,
                                counter,
                                kvs: local_kvs,
                                status: WindowStatus::Continue(item_begin),
                            });
                        }
                    };
                    drop(item_batch);
                    drop(item_permit);
                    local_kvs.extend(page.values);
                    match page.outcome {
                        WindowStatus::Continue(next) => {
                            sub_cursor = next;
                            if !batch_more {
                                sub_completed = true;
                                break;
                            }
                        }
                        status @ (WindowStatus::ReachedLimit(_) | WindowStatus::Exhausted) => {
                            return Ok(CollectWindow {
                                snapshot,
                                counter,
                                kvs: local_kvs,
                                status,
                            });
                        }
                    }
                }
                drop(batch_rx);
                if !sub_completed {
                    return Ok(CollectWindow {
                        snapshot,
                        counter,
                        kvs: local_kvs,
                        status: WindowStatus::Continue(sub_cursor),
                    });
                }
            }
            Ok(CollectWindow {
                snapshot,
                counter,
                kvs: local_kvs,
                status: WindowStatus::Exhausted,
            })
        };

        drive_with_background(consumer, producer).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn collect_serial_tail(
        &self,
        ctx: &ScanCtx<'_>,
        snapshot: ReadSnapshot,
        counter: Option<i64>,
        mut local_kvs: Vec<KeyValue>,
        mut local_cursor: Vec<u8>,
        effective_limit: Option<i64>,
        deadline: Instant,
    ) -> Result<CollectWindow, Error> {
        loop {
            if Instant::now() >= deadline {
                return Ok(CollectWindow {
                    snapshot,
                    counter,
                    kvs: local_kvs,
                    status: WindowStatus::Continue(local_cursor),
                });
            }
            let batch_limit = remaining_batch_cap(effective_limit, local_kvs.len());
            let page = match timeout_at(
                deadline,
                self.fetch_and_materialize_batch(
                    ctx,
                    (&local_cursor, ctx.window_stop),
                    batch_limit,
                ),
            )
            .await
            {
                Ok(Ok(page)) => page,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    return Ok(CollectWindow {
                        snapshot,
                        counter,
                        kvs: local_kvs,
                        status: WindowStatus::Continue(local_cursor),
                    });
                }
            };
            local_kvs.extend(page.values);
            match page.outcome {
                WindowStatus::Continue(next) => local_cursor = next,
                status @ (WindowStatus::ReachedLimit(_) | WindowStatus::Exhausted) => {
                    return Ok(CollectWindow {
                        snapshot,
                        counter,
                        kvs: local_kvs,
                        status,
                    });
                }
            }
        }
    }

    async fn count_range(
        &self,
        mut cursor: Vec<u8>,
        stop: Vec<u8>,
        mut source: SnapshotSource<'_>,
    ) -> Result<(ReadSnapshot, i64), Error> {
        if let Some(rev) = source.fixed_revision()
            && rev < self.cached_compact_revision()
        {
            return Err(Error::Compacted);
        }

        let mut total = 0i64;
        loop {
            if self.fence.is_lost() {
                return Err(Error::LeadershipLost);
            }
            let window = self
                .cluster
                .db
                .read(
                    TxOp::Range,
                    TxBudget::Op,
                    &(self, &cursor, &stop, source),
                    |tx, &(mvcc, cursor, stop, source)| {
                        Box::pin(mvcc.count_tx_window(
                            tx,
                            (cursor.as_slice(), stop.as_slice()),
                            source,
                            Instant::now() + SCAN_TX_DURATION,
                        ))
                    },
                )
                .await?;

            let snapshot = window.snapshot;
            total += window.live_count;
            match window.next_cursor {
                Some(next) => {
                    cursor = next;
                    source = SnapshotSource::Fixed(snapshot);
                }
                None => return Ok((snapshot, total)),
            }
        }
    }

    async fn count_tx_window(
        &self,
        tx: &Tx,
        bounds: (&[u8], &[u8]),
        source: SnapshotSource<'_>,
        deadline: Instant,
    ) -> Result<CountWindow, Error> {
        if bounds.0 >= bounds.1 {
            let (snapshot, _) = timeout_at(deadline, self.open_empty_window(tx, source))
                .await
                .map_err(|_| Error::Timeout)??;
            return Ok(CountWindow {
                snapshot,
                live_count: 0,
                next_cursor: None,
            });
        }

        let (snapshot, _, first_batch_opt) =
            timeout_at(deadline, self.open_first_batch(tx, bounds, source))
                .await
                .map_err(|_| Error::Timeout)??;
        let first_batch = first_batch_opt.expect("count source never skips first batch");

        let io_sem = Semaphore::new(self.config.scan_concurrency);
        let (first_live, first_next) = timeout_at(
            deadline,
            self.count_decoded_batch(tx, &io_sem, bounds, &first_batch, snapshot.read_revision),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        drop(first_batch);

        let Some(mut rest_start) = first_next else {
            return Ok(CountWindow {
                snapshot,
                live_count: first_live,
                next_cursor: None,
            });
        };

        let mut total_live = first_live;
        if Instant::now() >= deadline {
            return Ok(CountWindow {
                snapshot,
                live_count: total_live,
                next_cursor: Some(rest_start),
            });
        }

        let (second_live, second_next) = match timeout_at(
            deadline,
            self.fetch_and_count_batch(
                tx,
                &io_sem,
                (&rest_start, bounds.1),
                snapshot.read_revision,
            ),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return Ok(CountWindow {
                    snapshot,
                    live_count: total_live,
                    next_cursor: Some(rest_start),
                });
            }
        };
        total_live += second_live;
        let Some(next_after_second) = second_next else {
            return Ok(CountWindow {
                snapshot,
                live_count: total_live,
                next_cursor: None,
            });
        };
        rest_start = next_after_second;

        if Instant::now() >= deadline {
            return Ok(CountWindow {
                snapshot,
                live_count: total_live,
                next_cursor: Some(rest_start),
            });
        }

        let subranges =
            match timeout_at(deadline, split_subranges(tx, (&rest_start, bounds.1))).await {
                Ok(Ok(subranges)) => subranges,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    return Ok(CountWindow {
                        snapshot,
                        live_count: total_live,
                        next_cursor: Some(rest_start),
                    });
                }
            };

        if subranges.len() <= 1 {
            let (tail_live, tail_resume) = self
                .count_subrange(
                    tx,
                    &io_sem,
                    (&rest_start, bounds.1),
                    snapshot.read_revision,
                    deadline,
                )
                .await?;
            return Ok(CountWindow {
                snapshot,
                live_count: total_live + tail_live,
                next_cursor: tail_resume,
            });
        }

        let mut stream = stream::iter(subranges)
            .map(|(sub_begin, sub_end)| {
                let io_sem = &io_sem;
                async move {
                    self.count_subrange(
                        tx,
                        io_sem,
                        (&sub_begin, &sub_end),
                        snapshot.read_revision,
                        deadline,
                    )
                    .await
                }
            })
            .buffered(SPLIT_CONCURRENCY);

        let mut next_cursor = None;
        while let Some((sub_live, sub_resume)) = stream.try_next().await? {
            total_live += sub_live;
            if let Some(resume) = sub_resume {
                next_cursor = Some(resume);
                break;
            }
        }
        drop(stream);

        Ok(CountWindow {
            snapshot,
            live_count: total_live,
            next_cursor,
        })
    }

    async fn count_subrange(
        &self,
        tx: &Tx,
        io_sem: &Semaphore,
        bounds: (&[u8], &[u8]),
        read_revision: i64,
        deadline: Instant,
    ) -> Result<(i64, Option<Vec<u8>>), Error> {
        let mut cur = bounds.0.to_vec();
        let mut live = 0i64;
        loop {
            if Instant::now() >= deadline {
                return Ok((live, Some(cur)));
            }
            let (batch_live, next_cur) = match timeout_at(
                deadline,
                self.fetch_and_count_batch(tx, io_sem, (&cur, bounds.1), read_revision),
            )
            .await
            {
                Ok(Ok(res)) => res,
                Ok(Err(err)) => return Err(err),
                Err(_) => return Ok((live, Some(cur))),
            };
            live += batch_live;
            match next_cur {
                Some(next) => cur = next,
                None => return Ok((live, None)),
            }
        }
    }

    async fn open_empty_window(
        &self,
        tx: &Tx,
        source: SnapshotSource<'_>,
    ) -> Result<(ReadSnapshot, Option<i64>), Error> {
        let need_compact = source.need_compact();
        let (rv_opt, counter, compact) = futures::try_join!(
            async {
                if matches!(source, SnapshotSource::Fixed(_)) {
                    Ok(None)
                } else {
                    tx.get_read_version().await.map(Some).map_err(Error::from)
                }
            },
            async {
                if let SnapshotSource::LatestWithCounter(target) = source {
                    read_counter(tx, &self.cluster.layout, target)
                        .await
                        .map(Some)
                } else {
                    Ok(None)
                }
            },
            async {
                if need_compact {
                    self.refresh_compact_revision(tx, true).await.map(Some)
                } else {
                    Ok(None)
                }
            },
        )?;
        let snapshot = self.resolve_snapshot_from_parts(source, rv_opt, compact)?;
        Ok((snapshot, counter))
    }

    async fn open_first_batch(
        &self,
        tx: &Tx,
        bounds: (&[u8], &[u8]),
        source: SnapshotSource<'_>,
    ) -> Result<(ReadSnapshot, Option<i64>, Option<FdbValues>), Error> {
        if let SnapshotSource::LatestWithCounter(target) = source {
            let mut batch_ready = None;
            let mut batch_slot = std::pin::pin!(Some(self.fetch_latest_only(tx, bounds)));
            let mut auth = std::pin::pin!(async {
                futures::try_join!(
                    async { tx.get_read_version().await.map_err(Error::from) },
                    read_counter(tx, &self.cluster.layout, target),
                )
            });
            let auth_res = futures::future::poll_fn(|cx| {
                if let Some(fut) = batch_slot.as_mut().as_pin_mut()
                    && let Poll::Ready(res) = fut.poll(cx)
                {
                    batch_ready = Some(res);
                    batch_slot.set(None);
                }
                auth.as_mut().poll(cx)
            })
            .await;
            let (rv, count) = match auth_res {
                Ok(val) => val,
                Err(err) => {
                    batch_slot.set(None);
                    return Err(err);
                }
            };
            let current = self.cluster.codec.max_revision(rv);
            let snapshot = ReadSnapshot {
                read_revision: current,
                header_revision: current,
            };
            if count == 0 {
                batch_slot.set(None);
                return Ok((snapshot, Some(0), None));
            }
            let batch = match batch_ready {
                Some(res) => res?,
                None => {
                    batch_slot
                        .as_mut()
                        .as_pin_mut()
                        .expect("pending first batch future")
                        .await?
                }
            };
            batch_slot.set(None);
            return Ok((snapshot, Some(count), Some(batch)));
        }

        let need_compact = source.need_compact();
        let (rv_opt, compact, batch) = futures::try_join!(
            async {
                if matches!(source, SnapshotSource::Fixed(_)) {
                    Ok(None)
                } else {
                    tx.get_read_version().await.map(Some).map_err(Error::from)
                }
            },
            async {
                if need_compact {
                    self.refresh_compact_revision(tx, true).await.map(Some)
                } else {
                    Ok(None)
                }
            },
            self.fetch_latest_only(tx, bounds),
        )?;
        let snapshot = self.resolve_snapshot_from_parts(source, rv_opt, compact)?;
        Ok((snapshot, None, Some(batch)))
    }

    fn resolve_snapshot_from_parts(
        &self,
        source: SnapshotSource<'_>,
        rv_opt: Option<i64>,
        compact: Option<i64>,
    ) -> Result<ReadSnapshot, Error> {
        match source {
            SnapshotSource::Fixed(snapshot) => {
                if let Some(compact) = compact
                    && snapshot.read_revision < compact
                {
                    return Err(Error::Compacted);
                }
                Ok(snapshot)
            }
            SnapshotSource::Latest | SnapshotSource::LatestWithCounter(_) => {
                let rv = rv_opt.expect("non-fixed snapshot requires read version");
                let current = self.cluster.codec.max_revision(rv);
                Ok(ReadSnapshot {
                    read_revision: current,
                    header_revision: current,
                })
            }
            SnapshotSource::Historical(requested) => {
                let rv = rv_opt.expect("historical snapshot requires read version");
                let current = self.cluster.codec.max_revision(rv);
                let read_revision = resolve_read_revision(requested, current, compact)?;
                Ok(ReadSnapshot {
                    read_revision,
                    header_revision: current,
                })
            }
        }
    }

    fn lookup_page_count(&self, start: &[u8], end: Option<&Bytes>, revision: i64) -> Option<i64> {
        let key = PageCountKey {
            start: Bytes::copy_from_slice(start),
            end: end.cloned(),
            revision,
        };
        let hit = self
            .page_counts
            .lock()
            .expect("page count cache poisoned")
            .get(&key);
        record_page_count_lookup(hit.is_some());
        hit
    }

    fn record_page_count(&self, start: Bytes, end: Option<Bytes>, revision: i64, remaining: i64) {
        self.page_counts
            .lock()
            .expect("page count cache poisoned")
            .insert(
                PageCountKey {
                    start,
                    end,
                    revision,
                },
                remaining,
            );
    }

    async fn fetch_latest_only(&self, tx: &Tx, bounds: (&[u8], &[u8])) -> Result<FdbValues, Error> {
        record_range_get_range();
        tx.get_range(
            &RangeOption {
                limit: Some(self.config.scan_batch),
                mode: StreamingMode::WantAll,
                ..RangeOption::from(bounds)
            },
            1,
            true,
        )
        .await
        .map_err(Error::from)
    }

    async fn fetch_and_materialize_batch(
        &self,
        ctx: &ScanCtx<'_>,
        bounds: (&[u8], &[u8]),
        limit: Option<usize>,
    ) -> Result<CollectBatch, Error> {
        let batch = self.fetch_latest_only(ctx.tx, bounds).await?;
        self.materialize_batch(ctx, bounds, &batch, limit).await
    }

    async fn fetch_and_count_batch(
        &self,
        tx: &Tx,
        io_sem: &Semaphore,
        bounds: (&[u8], &[u8]),
        read_revision: i64,
    ) -> Result<(i64, Option<Vec<u8>>), Error> {
        let batch = self.fetch_latest_only(tx, bounds).await?;
        self.count_decoded_batch(tx, io_sem, bounds, &batch, read_revision)
            .await
    }

    async fn materialize_batch(
        &self,
        ctx: &ScanCtx<'_>,
        bounds: (&[u8], &[u8]),
        batch: &FdbValues,
        limit: Option<usize>,
    ) -> Result<CollectBatch, Error> {
        let cap = limit.unwrap_or(usize::MAX);
        let read_revision = ctx.read_revision;
        let fetch_value = ctx.fetch_value;
        let mut candidates = Vec::with_capacity(batch.len().min(cap));
        let mut confirmed_live = 0usize;
        for index in 0..batch.len() {
            let key = match self.cluster.layout.unpack_latest_key(batch[index].key()) {
                Ok(key) => key,
                Err(err) => {
                    candidates.push(BatchCandidate::DecodeError(err));
                    break;
                }
            };
            let latest = match LatestRecord::decode(batch[index].value(), &key) {
                Ok(latest) => latest,
                Err(err) => {
                    candidates.push(BatchCandidate::DecodeError(err));
                    break;
                }
            };
            let latest_rev = self.cluster.codec.to_revision(latest.mod_commit);
            if latest_rev <= read_revision {
                if latest.is_tombstone() {
                    record_range_tombstone();
                    self.cache.evict_up_to(&key, latest.mod_commit);
                    continue;
                }
                let meta = match latest.view(latest_rev) {
                    Some(meta) => meta,
                    None => {
                        candidates.push(BatchCandidate::DecodeError(Error::data_loss(
                            "live record without view",
                            &key,
                        )));
                        break;
                    }
                };
                confirmed_live += 1;
                if !fetch_value {
                    candidates.push(BatchCandidate::Ready {
                        index,
                        kv: kv_from_meta(&key, &meta, Bytes::new()),
                    });
                } else if meta.raw_len == 0 && meta.chunks == 0 {
                    self.cache.record_commit_hint(
                        &key,
                        CommitHint {
                            commit: meta.commit,
                            chunks: 0,
                        },
                    );
                    candidates.push(BatchCandidate::Ready {
                        index,
                        kv: kv_from_meta(&key, &meta, Bytes::new()),
                    });
                } else if let Some(cached) =
                    self.cache
                        .lookup_value(&key, meta.commit, meta.raw_len, meta.chunks)
                {
                    self.cache.record_commit_hint(
                        &key,
                        CommitHint {
                            commit: meta.commit,
                            chunks: meta.chunks,
                        },
                    );
                    candidates.push(BatchCandidate::Ready {
                        index,
                        kv: kv_from_meta(&key, &meta, cached),
                    });
                } else {
                    candidates.push(BatchCandidate::NeedValue { index, key, meta });
                }
                if confirmed_live >= cap {
                    break;
                }
            } else {
                if latest.is_tombstone() {
                    record_range_tombstone();
                    self.cache.evict_up_to(&key, latest.mod_commit);
                }
                candidates.push(BatchCandidate::NeedHistorical { index, key });
            }
        }

        let eager_multichunk = fetch_value && candidates.len() <= cap;
        let (selected, last_index) = select_batch_rows(
            candidates,
            cap,
            fetch_value,
            self.config.scan_concurrency,
            |key| async move {
                let _permit = ctx.io_sem.acquire().await.expect("scan semaphore open");
                historical_visible_at(
                    ctx.tx,
                    &self.cluster.layout,
                    self.cluster.codec,
                    &key,
                    read_revision,
                    fetch_value,
                    eager_multichunk,
                )
                .await
            },
        )
        .await?;

        let has_need_value = selected
            .iter()
            .any(|row| matches!(row, SelectedRow::NeedValue { .. }));
        let values: Vec<KeyValue> = if !has_need_value {
            selected
                .into_iter()
                .map(|row| match row {
                    SelectedRow::Ready(kv) => kv,
                    SelectedRow::NeedValue { .. } => unreachable!(),
                })
                .collect()
        } else {
            let mut slots: Vec<Option<KeyValue>> = Vec::with_capacity(selected.len());
            let mut fetches = Vec::new();
            for (pos, row) in selected.into_iter().enumerate() {
                match row {
                    SelectedRow::Ready(kv) => slots.push(Some(kv)),
                    SelectedRow::NeedValue {
                        key,
                        meta,
                        is_latest,
                    } => {
                        slots.push(None);
                        fetches.push((pos, key, meta, is_latest));
                    }
                }
            }
            let fetched: Vec<(usize, KeyValue)> = stream::iter(fetches)
                .map(|(pos, key, meta, is_latest)| async move {
                    let _permit = ctx.io_sem.acquire().await.expect("scan semaphore open");
                    let kv = read_kv(ctx.tx, &self.cluster.layout, &key, &meta, true).await?;
                    if is_latest {
                        self.cache.record_commit_hint(
                            &key,
                            CommitHint {
                                commit: meta.commit,
                                chunks: meta.chunks,
                            },
                        );
                    }
                    Ok::<_, Error>((pos, kv))
                })
                .buffer_unordered(self.config.scan_concurrency)
                .try_collect()
                .await?;
            for (pos, kv) in fetched {
                slots[pos] = Some(kv);
            }
            slots
                .into_iter()
                .map(|slot| slot.expect("all selected rows materialized"))
                .collect()
        };

        let reached_limit_at = limit
            .is_some_and(|cap| values.len() == cap)
            .then(|| last_index.expect("limit reached implies at least one row"));
        let outcome = batch_window_status(
            bounds,
            ctx.window_stop,
            batch.len(),
            batch.more(),
            |i| batch[i].key(),
            reached_limit_at,
        )?;

        Ok(CollectBatch { values, outcome })
    }

    async fn count_decoded_batch(
        &self,
        tx: &Tx,
        io_sem: &Semaphore,
        bounds: (&[u8], &[u8]),
        batch: &FdbValues,
        read_revision: i64,
    ) -> Result<(i64, Option<Vec<u8>>), Error> {
        let mut live_count = 0i64;
        let mut historical_keys = Vec::new();
        for index in 0..batch.len() {
            let key = self.cluster.layout.unpack_latest_key(batch[index].key())?;
            let latest = LatestRecord::decode(batch[index].value(), &key)?;
            let latest_rev = self.cluster.codec.to_revision(latest.mod_commit);
            if latest_rev <= read_revision {
                if latest.is_tombstone() {
                    record_range_tombstone();
                } else {
                    live_count += 1;
                }
            } else {
                if latest.is_tombstone() {
                    record_range_tombstone();
                }
                historical_keys.push(key);
            }
        }
        if !historical_keys.is_empty() {
            let mut resolved = stream::iter(historical_keys)
                .map(|key| async move {
                    let _permit = io_sem.acquire().await.expect("scan semaphore open");
                    historical_visible_at(
                        tx,
                        &self.cluster.layout,
                        self.cluster.codec,
                        &key,
                        read_revision,
                        false,
                        false,
                    )
                    .await
                })
                .buffer_unordered(self.config.scan_concurrency);
            while let Some(found) = resolved.try_next().await? {
                if found.is_some() {
                    live_count += 1;
                }
            }
        }

        let next_cursor = next_batch_cursor(bounds.0, batch)?;
        Ok((live_count, next_cursor))
    }
}
