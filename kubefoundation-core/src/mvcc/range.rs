// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::future::Future;

use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use tokio::time::{Instant, timeout_at};

use super::cache::CacheWritePolicy;
use super::counter::{counter_target, read_counter};
use super::value::{kv_from_meta, race_prefetch, read_historical};
use super::{AuxFuture, Mvcc, race_aux};
use crate::Error;
use crate::command::{KeySpan, KeyValue, RangeQuery, RangeResult};
use crate::fdb::{FdbValues, RangeOption, StreamingMode, Tx, TxBudget, TxOp};
use crate::layout::{KeyValueMeta, LatestRecord, check_bound_len};
use crate::metrics::{
    RangeScanMode, record_page_count_lookup, record_range_scan, record_range_split,
    record_range_tombstone,
};
use crate::util::continue_key;

const SPLIT_CHUNK_BYTES: i64 = 512 * 1024;
const SPLIT_CONCURRENCY: usize = 12;
const SEGMENT_MAX_BATCHES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadSnapshot {
    read_revision: i64,
    header_revision: i64,
}

#[derive(Clone, Copy)]
enum SnapshotSource {
    Latest,
    Historical(i64),
    Fixed(ReadSnapshot),
}

impl SnapshotSource {
    fn fixed_revision(self) -> Option<i64> {
        match self {
            Self::Historical(rev) => Some(rev),
            Self::Fixed(snapshot) => Some(snapshot.read_revision),
            Self::Latest => None,
        }
    }
}

fn snapshot_source(revision: i64) -> SnapshotSource {
    if revision > 0 {
        SnapshotSource::Historical(revision)
    } else {
        SnapshotSource::Latest
    }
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

trait Sink: Default + Send {
    fn count(&self) -> usize;
    fn append(&mut self, other: Self);
    fn resolve_group(
        mvcc: &Mvcc,
        tx: &Tx,
        group: Vec<(Bytes, RowVersion)>,
        read_revision: i64,
        fetch_value: bool,
    ) -> impl Future<Output = Result<Self, Error>> + Send;
}

impl Sink for Vec<KeyValue> {
    fn count(&self) -> usize {
        self.len()
    }

    fn append(&mut self, other: Self) {
        if self.is_empty() {
            *self = other;
        } else {
            self.extend(other);
        }
    }

    fn resolve_group(
        mvcc: &Mvcc,
        tx: &Tx,
        group: Vec<(Bytes, RowVersion)>,
        read_revision: i64,
        fetch_value: bool,
    ) -> impl Future<Output = Result<Self, Error>> + Send {
        mvcc.collect_group(tx, group, read_revision, fetch_value)
    }
}

#[derive(Default)]
struct LiveCount(usize);

impl Sink for LiveCount {
    fn count(&self) -> usize {
        self.0
    }

    fn append(&mut self, other: Self) {
        self.0 += other.0;
    }

    async fn resolve_group(
        mvcc: &Mvcc,
        tx: &Tx,
        group: Vec<(Bytes, RowVersion)>,
        read_revision: i64,
        _fetch_value: bool,
    ) -> Result<Self, Error> {
        mvcc.count_group(tx, group, read_revision).await.map(Self)
    }
}

enum PendingSlot {
    Value {
        idx: usize,
        key: Bytes,
        meta: KeyValueMeta,
    },
    Historical {
        idx: usize,
        key: Bytes,
    },
}

struct Row {
    key: Bytes,
    latest: LatestRecord,
}

enum RowVersion {
    Absent,
    Live(KeyValueMeta),
    Historical,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct PageCountKey {
    start: Bytes,
    end: Option<Bytes>,
    revision: i64,
}

#[derive(Clone, Copy)]
enum PageTotal<'a> {
    Unknown,
    Counter(&'a [u8]),
    Known(i64),
}

struct ScanArgs<'a> {
    bounds: (&'a [u8], &'a [u8]),
    source: SnapshotSource,
    total: PageTotal<'a>,
    limit: Option<usize>,
    fetch_value: bool,
}

enum WindowEnd {
    Continue(Vec<u8>),
    Full(ScanTail),
    Exhausted,
}

struct Window<S> {
    snapshot: ReadSnapshot,
    counter: Option<i64>,
    rows: S,
    end: WindowEnd,
}

struct ScanOut<S> {
    snapshot: ReadSnapshot,
    known_total: Option<i64>,
    rows: S,
    rest: Option<ScanTail>,
}

struct ScanTail {
    cursor: Vec<u8>,
    buffered: VecDeque<Row>,
    source_done: bool,
}

struct SegmentPage {
    rows: Vec<Row>,
    tail: Option<(Vec<u8>, Vec<u8>)>,
}

enum FeedNext<'a> {
    Split {
        cursor: Vec<u8>,
        max_segments: usize,
        segment_rows: usize,
    },
    Sequential(Vec<u8>),
    Segments {
        stream: BoxStream<'a, Result<SegmentPage, Error>>,
        remaining: usize,
        tail: Option<(Vec<u8>, Vec<u8>)>,
    },
    Done,
}

/// Adaptive `SUB_LATEST` row stream that switches to 512 KiB / 12-way parallel split scans
/// for large list and page ranges while preserving key order.
struct RowFeed<'a> {
    mvcc: &'a Mvcc,
    tx: &'a Tx,
    stop: &'a [u8],
    rows: VecDeque<Row>,
    next: FeedNext<'a>,
}

impl<'a> RowFeed<'a> {
    fn new(
        mvcc: &'a Mvcc,
        tx: &'a Tx,
        bounds: (&'a [u8], &'a [u8]),
        first: Option<FdbValues>,
        limit: Option<usize>,
        total: Option<usize>,
    ) -> Result<Self, Error> {
        let mut feed = Self {
            mvcc,
            tx,
            stop: bounds.1,
            rows: VecDeque::new(),
            next: FeedNext::Done,
        };
        if let Some(batch) = first
            && let Some(cursor) = mvcc.decode_rows(&batch, bounds.0, &mut feed.rows)?
        {
            let remaining = limit.map(|cap| cap.saturating_sub(batch.len()));
            let segment_rows = batch.len() * SEGMENT_MAX_BATCHES;
            feed.next = match remaining {
                Some(n) if n <= mvcc.config.scan_batch => FeedNext::Sequential(cursor),
                _ if limit == total => FeedNext::Split {
                    cursor,
                    max_segments: usize::MAX,
                    segment_rows: usize::MAX,
                },
                Some(n) if total.is_some() && n / segment_rows >= 2 => FeedNext::Split {
                    cursor,
                    max_segments: (n / segment_rows).min(SPLIT_CONCURRENCY),
                    segment_rows,
                },
                _ => FeedNext::Sequential(cursor),
            };
        }
        Ok(feed)
    }

    async fn fill(&mut self, min_rows: usize, budget: Option<usize>) -> Result<(), Error> {
        debug_assert!(budget.is_none_or(|limit| min_rows <= limit));
        let scan_batch = self.mvcc.config.scan_batch;
        while self.rows.len() < min_rows {
            let batch_size =
                budget.map_or(scan_batch, |limit| scan_batch.min(limit - self.rows.len()));
            match std::mem::replace(&mut self.next, FeedNext::Done) {
                FeedNext::Done => return Ok(()),
                FeedNext::Split {
                    cursor,
                    max_segments,
                    segment_rows,
                } => {
                    self.next = self.plan(cursor, max_segments, segment_rows).await?;
                }
                FeedNext::Sequential(cursor) => {
                    let batch = self
                        .mvcc
                        .fetch_latest_batch(self.tx, (&cursor, self.stop), batch_size)
                        .await?;
                    self.next = self
                        .mvcc
                        .decode_rows(&batch, &cursor, &mut self.rows)?
                        .map_or(FeedNext::Done, FeedNext::Sequential);
                }
                FeedNext::Segments {
                    mut stream,
                    remaining,
                    tail,
                } => {
                    let next_tail = if let Some((cur, end)) = tail {
                        let batch = self
                            .mvcc
                            .fetch_latest_batch(self.tx, (&cur, &end), batch_size)
                            .await?;
                        self.mvcc
                            .decode_rows(&batch, &cur, &mut self.rows)?
                            .map(|next| (next, end))
                    } else if remaining > 0 {
                        let Some(page) = stream.next().await else {
                            return Ok(());
                        };
                        let page = page?;
                        self.rows.extend(page.rows);
                        if page.tail.is_some() || remaining > 1 {
                            self.next = FeedNext::Segments {
                                stream,
                                remaining: remaining - 1,
                                tail: page.tail,
                            };
                        }
                        continue;
                    } else {
                        return Ok(());
                    };
                    if next_tail.is_some() || remaining > 0 {
                        self.next = FeedNext::Segments {
                            stream,
                            remaining,
                            tail: next_tail,
                        };
                    }
                }
            }
        }
        Ok(())
    }

    async fn plan(
        &mut self,
        cursor: Vec<u8>,
        max_segments: usize,
        segment_rows: usize,
    ) -> Result<FeedNext<'a>, Error> {
        let (mvcc, tx) = (self.mvcc, self.tx);
        let subranges = split_subranges(tx, (&cursor, self.stop), max_segments).await?;
        if subranges.len() <= 1 {
            return Ok(FeedNext::Sequential(cursor));
        }
        let remaining = subranges.len();
        Ok(FeedNext::Segments {
            stream: stream::iter(subranges)
                .map(move |(begin, end)| mvcc.read_segment(tx, begin, end, segment_rows))
                .buffered(SPLIT_CONCURRENCY.min(remaining))
                .boxed(),
            remaining,
            tail: None,
        })
    }

    fn is_source_done(&self) -> bool {
        matches!(self.next, FeedNext::Done)
    }

    fn is_exhausted(&self) -> bool {
        self.rows.is_empty() && self.is_source_done()
    }

    fn take_group(
        &mut self,
        read_revision: i64,
        cap: Option<usize>,
        max_rows: usize,
    ) -> (Vec<(Bytes, RowVersion)>, usize) {
        let mut group = Vec::new();
        let mut candidates = 0usize;
        let mut confirmed_live = 0usize;
        while group.len() < max_rows && cap.is_none_or(|cap| candidates < cap) {
            let Some(row) = self.rows.pop_front() else {
                break;
            };
            let version = self.mvcc.row_version(&row.key, &row.latest, read_revision);
            if !matches!(version, RowVersion::Absent) {
                candidates += 1;
                confirmed_live += usize::from(matches!(version, RowVersion::Live(_)));
            }
            group.push((row.key, version));
        }
        (group, confirmed_live)
    }
}

async fn split_subranges(
    tx: &Tx,
    bounds: (&[u8], &[u8]),
    max_segments: usize,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
    let split_keys = tx
        .get_range_split_points(bounds.0, bounds.1, SPLIT_CHUNK_BYTES)
        .await?;
    let subranges = {
        let raw_points: Vec<&[u8]> = split_keys
            .iter()
            .map(|k| k.key())
            .filter(|point| *point > bounds.0)
            .take(max_segments - 1)
            .collect();
        build_subranges(bounds.0, bounds.1, &raw_points)
    };
    drop(split_keys);
    record_range_split(subranges.len());
    Ok(subranges)
}

fn check_span_bounds(span: &KeySpan) -> Result<(), Error> {
    check_bound_len(span.start())?;
    if let KeySpan::Range { end, .. } = span {
        check_bound_len(end)?;
    }
    Ok(())
}

pub(super) fn validate_range(query: &RangeQuery) -> Result<(), Error> {
    match query {
        RangeQuery::Point { key, .. } => {
            if key.is_empty() {
                return Err(Error::Invalid("key is not provided"));
            }
            check_bound_len(key)
        }
        RangeQuery::Count { span, .. }
        | RangeQuery::List { span, .. }
        | RangeQuery::Page { span, .. } => check_span_bounds(span),
    }
}

impl Mvcc {
    pub(crate) async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        validate_range(&query)?;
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

    fn row_version(&self, key: &[u8], latest: &LatestRecord, read_revision: i64) -> RowVersion {
        let revision = self.cluster.codec.to_revision(latest.mod_commit);
        if latest.is_tombstone() {
            record_range_tombstone();
            self.cache.evict_up_to(key, latest.mod_commit);
        }
        if revision > read_revision {
            if !latest.is_tombstone() {
                self.cache.evict_before(key, latest.mod_commit);
            }
            return RowVersion::Historical;
        }
        latest
            .view(revision)
            .map_or(RowVersion::Absent, RowVersion::Live)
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
        let mut prefetch = if revision == 0 {
            self.prefetch_live(tx, key)
        } else {
            None
        };
        let (snapshot, latest_raw) = race_prefetch(
            async {
                futures::try_join!(self.read_snapshot(tx, snapshot_source(revision)), async {
                    tx.get(&self.cluster.layout.pack_latest_key(key), true)
                        .await
                        .map_err(Error::from)
                },)
            },
            &mut prefetch,
        )
        .await?;
        let read_revision = snapshot.read_revision;
        let kv = match latest_raw {
            None => {
                self.cache
                    .evict_up_to(key, self.cluster.codec.to_commit(snapshot.header_revision));
                None
            }
            Some(raw) => {
                let latest = LatestRecord::decode(&raw, key)?;
                match self.row_version(key, &latest, read_revision) {
                    RowVersion::Absent => None,
                    RowVersion::Historical => {
                        read_historical(
                            tx,
                            &self.cluster.layout,
                            self.cluster.codec,
                            key,
                            read_revision,
                            true,
                        )
                        .await?
                    }
                    RowVersion::Live(meta) => {
                        let value = self
                            .live_value(tx, key, &meta, prefetch, CacheWritePolicy::FillValue)
                            .await?;
                        Some(kv_from_meta(key, &meta, value))
                    }
                }
            }
        };
        Ok(RangeResult {
            count: i64::from(kv.is_some()),
            kvs: kv.into_iter().collect(),
            more: false,
            revision: snapshot.header_revision,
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
        let out = self
            .scan::<LiveCount>(
                begin,
                stop,
                snapshot_source(revision),
                PageTotal::Unknown,
                None,
                false,
            )
            .await?;
        record_range_scan(RangeScanMode::Unbounded, started.elapsed());
        Ok(RangeResult {
            kvs: Vec::new(),
            more: false,
            count: out.rows.0 as i64,
            revision: out.snapshot.header_revision,
        })
    }

    async fn range_fast_count(&self, target: &[u8]) -> Result<RangeResult, Error> {
        let (snapshot, count) = self
            .cluster
            .db
            .read(
                TxOp::RangeCounter,
                TxBudget::Op,
                &(self, target),
                |tx, &(mvcc, target)| {
                    Box::pin(async move {
                        futures::try_join!(
                            mvcc.read_snapshot(tx, SnapshotSource::Latest),
                            read_counter(tx, &mvcc.cluster.layout, target),
                        )
                    })
                },
            )
            .await?;

        Ok(RangeResult {
            kvs: Vec::new(),
            more: false,
            count,
            revision: snapshot.header_revision,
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
            .scan::<Vec<KeyValue>>(
                begin,
                stop,
                snapshot_source(revision),
                PageTotal::Unknown,
                None,
                !keys_only,
            )
            .await?;
        record_range_scan(RangeScanMode::Unbounded, started.elapsed());
        Ok(RangeResult {
            count: out.rows.len() as i64,
            kvs: out.rows,
            more: false,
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

        let total = if revision > 0 {
            self.lookup_page_count(span.start(), end.as_ref(), revision)
                .map_or(PageTotal::Unknown, PageTotal::Known)
        } else {
            counter_target(span, 0).map_or(PageTotal::Unknown, PageTotal::Counter)
        };
        let out = self
            .scan::<Vec<KeyValue>>(
                begin,
                stop.clone(),
                snapshot_source(revision),
                total,
                Some(usize::try_from(limit).unwrap_or(usize::MAX)),
                !keys_only,
            )
            .await?;
        let taken = out.rows.len() as i64;

        let mut did_tail_count = false;
        let count = match out.known_total {
            Some(total) => {
                if out.rest.is_none() && taken != total {
                    return Err(Error::data_loss("range counter mismatch", span.start()));
                }
                total
            }
            None => {
                let mut count = taken;
                if let Some(tail) = out.rest {
                    let (buffered, next) = self.count_buffered(tail, out.snapshot.read_revision);
                    count += buffered;
                    if let Some(next) = next {
                        did_tail_count = true;
                        let tail = self
                            .scan::<LiveCount>(
                                next,
                                stop,
                                SnapshotSource::Fixed(out.snapshot),
                                PageTotal::Unknown,
                                None,
                                false,
                            )
                            .await?;
                        count += tail.rows.0 as i64;
                    }
                }
                count
            }
        };

        let more = count > taken;
        // Cache remaining count for the next page cursor so consecutive pages skip tail scans.
        if more && let Some(last) = out.rows.last() {
            self.record_page_count(
                continue_key(&last.key).into(),
                end,
                out.snapshot.read_revision,
                count - taken,
            );
        }
        let mode = if did_tail_count {
            RangeScanMode::PageTail
        } else {
            RangeScanMode::Bounded
        };
        record_range_scan(mode, started.elapsed());
        Ok(RangeResult {
            kvs: out.rows,
            more,
            count,
            revision: out.snapshot.header_revision,
        })
    }

    fn count_buffered(&self, tail: ScanTail, revision: i64) -> (i64, Option<Vec<u8>>) {
        let mut count = 0;
        for row in &tail.buffered {
            match self.row_version(&row.key, &row.latest, revision) {
                RowVersion::Absent => {}
                RowVersion::Historical => {
                    return (count, Some(self.cluster.layout.pack_latest_key(&row.key)));
                }
                RowVersion::Live(meta) => {
                    self.cache
                        .observe_live(&row.key, &meta, CacheWritePolicy::EvictOnly);
                    count += 1;
                }
            }
        }
        if tail.source_done {
            return (count, None);
        }
        let cursor = match tail.buffered.back() {
            Some(row) => continue_key(&self.cluster.layout.pack_latest_key(&row.key)),
            None => tail.cursor,
        };
        (count, Some(cursor))
    }

    async fn scan<S: Sink>(
        &self,
        mut cursor: Vec<u8>,
        stop: Vec<u8>,
        mut source: SnapshotSource,
        mut total: PageTotal<'_>,
        mut limit: Option<usize>,
        fetch_value: bool,
    ) -> Result<ScanOut<S>, Error> {
        if let Some(rev) = source.fixed_revision()
            && rev < self.cached_compact_revision()
        {
            return Err(Error::Compacted);
        }
        let mut rows = S::default();
        let mut known_total = None;
        loop {
            if self.fence.is_lost() {
                return Err(Error::LeadershipLost);
            }
            let args = ScanArgs {
                bounds: (&cursor, &stop),
                source,
                total,
                limit,
                fetch_value,
            };
            let window: Window<S> = self
                .cluster
                .db
                .read(
                    TxOp::Range,
                    TxBudget::Op,
                    &(self, &args),
                    |tx, &(mvcc, args)| Box::pin(mvcc.scan_window(tx, args)),
                )
                .await?;
            if let Some(count) = window.counter {
                known_total.get_or_insert(count);
                total = PageTotal::Known(count - window.rows.count() as i64);
            }
            limit = limit.map(|cap| cap.saturating_sub(window.rows.count()));
            rows.append(window.rows);
            let rest = match window.end {
                WindowEnd::Continue(next) => {
                    cursor = next;
                    // Pin the logical snapshot across 2s soft-window transaction rollovers.
                    source = SnapshotSource::Fixed(window.snapshot);
                    continue;
                }
                WindowEnd::Full(tail) => Some(tail),
                WindowEnd::Exhausted => None,
            };
            return Ok(ScanOut {
                snapshot: window.snapshot,
                known_total,
                rows,
                rest,
            });
        }
    }

    async fn scan_window<S: Sink>(&self, tx: &Tx, args: &ScanArgs<'_>) -> Result<Window<S>, Error> {
        let deadline = Instant::now() + super::SCAN_WINDOW;
        let (snapshot, counter, first) = self.open_window(tx, args).await?;
        let total = counter.map(|count| usize::try_from(count).unwrap_or(usize::MAX));
        let limit = match (args.limit, total) {
            (Some(cap), Some(total)) => Some(cap.min(total)),
            _ => args.limit.or(total),
        };
        let mut rows = S::default();
        let window = |rows, end| Window {
            snapshot,
            counter,
            rows,
            end,
        };
        if limit == Some(0) {
            return Ok(window(rows, WindowEnd::Exhausted));
        }

        let mut feed = RowFeed::new(self, tx, args.bounds, first, limit, total)?;
        let mut cursor = args.bounds.0.to_vec();
        let mut consumed = false;
        loop {
            if consumed && Instant::now() >= deadline {
                return Ok(window(rows, WindowEnd::Continue(cursor)));
            }
            let remaining = limit.map(|cap| cap - rows.count());
            if feed.rows.is_empty() {
                let filled = if consumed {
                    timeout_at(deadline, feed.fill(1, remaining)).await.ok()
                } else {
                    Some(feed.fill(1, remaining).await)
                };
                let Some(filled) = filled else {
                    return Ok(window(rows, WindowEnd::Continue(cursor)));
                };
                filled?;
                if feed.rows.is_empty() {
                    return Ok(window(rows, WindowEnd::Exhausted));
                }
            }

            let (group, confirmed_live) =
                feed.take_group(snapshot.read_revision, remaining, self.config.scan_batch);
            let last_key = group.last().map(|(key, _)| key.clone());
            let remaining_after = remaining.map(|rem| rem.saturating_sub(confirmed_live));
            let hit_limit = {
                let target = remaining_after
                    .unwrap_or(usize::MAX)
                    .min(self.config.scan_batch);
                let budget =
                    remaining_after.filter(|_| counter.is_some() && confirmed_live == group.len());
                let mut prefetch = (feed.rows.len() < target && !feed.is_source_done())
                    .then(|| AuxFuture::new(feed.fill(target, budget)));
                let resolve =
                    S::resolve_group(self, tx, group, snapshot.read_revision, args.fetch_value);
                let resolved = if consumed {
                    match timeout_at(deadline, race_aux(resolve, prefetch.as_mut())).await {
                        Ok(res) => res?,
                        Err(_) => return Ok(window(rows, WindowEnd::Continue(cursor))),
                    }
                } else {
                    race_aux(resolve, prefetch.as_mut()).await?
                };
                rows.append(resolved);
                if let Some(last) = last_key {
                    cursor = self.cluster.layout.pack_latest_key(&last);
                    cursor.push(0);
                }
                consumed = true;
                if limit.is_some_and(|cap| rows.count() >= cap) {
                    Some(match prefetch {
                        None => true,
                        Some(mut aux) => aux.take_ready().is_some_and(|res| res.is_ok()),
                    })
                } else {
                    if let Some(mut aux) = prefetch {
                        if Instant::now() >= deadline {
                            return Ok(window(rows, WindowEnd::Continue(cursor)));
                        }
                        match timeout_at(deadline, aux.finish()).await {
                            Ok(res) => res?,
                            Err(_) => return Ok(window(rows, WindowEnd::Continue(cursor))),
                        }
                    }
                    None
                }
            };
            if let Some(prefetched_ok) = hit_limit {
                let end = if prefetched_ok && feed.is_exhausted() {
                    WindowEnd::Exhausted
                } else {
                    WindowEnd::Full(ScanTail {
                        cursor,
                        source_done: prefetched_ok && feed.is_source_done(),
                        buffered: feed.rows,
                    })
                };
                return Ok(window(rows, end));
            }
        }
    }

    async fn open_window(
        &self,
        tx: &Tx,
        args: &ScanArgs<'_>,
    ) -> Result<(ReadSnapshot, Option<i64>, Option<FdbValues>), Error> {
        let cap = self.config.scan_batch.min(args.limit.unwrap_or(usize::MAX));
        let batch_size = match args.total {
            PageTotal::Unknown => self.config.scan_batch,
            PageTotal::Counter(_) => cap,
            PageTotal::Known(count) => cap.min(usize::try_from(count).unwrap_or(usize::MAX)),
        };
        let mut first_aux = (batch_size != 0 && args.bounds.0 < args.bounds.1)
            .then(|| AuxFuture::new(self.fetch_latest_batch(tx, args.bounds, batch_size)));
        let (snapshot, counter) = race_aux(
            async {
                futures::try_join!(self.read_snapshot(tx, args.source), async {
                    match args.total {
                        PageTotal::Counter(target) => {
                            read_counter(tx, &self.cluster.layout, target)
                                .await
                                .map(Some)
                        }
                        PageTotal::Known(count) => Ok(Some(count)),
                        PageTotal::Unknown => Ok(None),
                    }
                },)
            },
            first_aux.as_mut(),
        )
        .await?;
        let first = match first_aux {
            Some(mut aux) if counter != Some(0) => Some(aux.finish().await?),
            _ => None,
        };
        Ok((snapshot, counter, first))
    }

    async fn read_snapshot(&self, tx: &Tx, source: SnapshotSource) -> Result<ReadSnapshot, Error> {
        if let SnapshotSource::Fixed(snapshot) = source {
            if snapshot.read_revision < self.refresh_compact_revision(tx, true).await? {
                return Err(Error::Compacted);
            }
            return Ok(snapshot);
        }
        let ((), rv, compact) = futures::try_join!(
            self.fence_read(tx),
            async { tx.get_read_version().await.map_err(Error::from) },
            async {
                if matches!(source, SnapshotSource::Historical(_)) {
                    self.refresh_compact_revision(tx, true).await
                } else {
                    Ok(0)
                }
            },
        )?;
        let header_revision = self.cluster.codec.max_revision(rv);
        let read_revision = source.fixed_revision().unwrap_or(header_revision);
        if read_revision > header_revision {
            return Err(Error::FutureRevision);
        }
        if read_revision < compact {
            return Err(Error::Compacted);
        }
        Ok(ReadSnapshot {
            read_revision,
            header_revision,
        })
    }

    async fn count_group(
        &self,
        tx: &Tx,
        group: Vec<(Bytes, RowVersion)>,
        read_revision: i64,
    ) -> Result<usize, Error> {
        let mut live = 0usize;
        let mut historical = Vec::new();
        for (key, version) in group {
            match version {
                RowVersion::Absent => {}
                RowVersion::Historical => historical.push(key),
                RowVersion::Live(meta) => {
                    self.cache
                        .observe_live(&key, &meta, CacheWritePolicy::EvictOnly);
                    live += 1;
                }
            }
        }
        if !historical.is_empty() {
            let mut hist = stream::iter(historical)
                .map(|key| async move {
                    read_historical(
                        tx,
                        &self.cluster.layout,
                        self.cluster.codec,
                        &key,
                        read_revision,
                        false,
                    )
                    .await
                    .map(|kv| usize::from(kv.is_some()))
                })
                .buffer_unordered(self.config.scan_concurrency);
            while let Some(found) = hist.try_next().await? {
                live += found;
            }
        }
        Ok(live)
    }

    async fn collect_group(
        &self,
        tx: &Tx,
        group: Vec<(Bytes, RowVersion)>,
        read_revision: i64,
        fetch_value: bool,
    ) -> Result<Vec<KeyValue>, Error> {
        let mut slots: Vec<Option<KeyValue>> = Vec::with_capacity(group.len());
        let mut pending: Vec<PendingSlot> = Vec::new();
        for (key, version) in group {
            let idx = slots.len();
            let meta = match version {
                RowVersion::Absent => continue,
                RowVersion::Historical => {
                    slots.push(None);
                    pending.push(PendingSlot::Historical { idx, key });
                    continue;
                }
                RowVersion::Live(meta) => meta,
            };
            let value = if fetch_value {
                self.cache
                    .cached_live_value(&key, &meta, CacheWritePolicy::HintOnly, None)
            } else {
                self.cache
                    .observe_live(&key, &meta, CacheWritePolicy::EvictOnly);
                Some(Bytes::new())
            };
            if let Some(value) = value {
                slots.push(Some(kv_from_meta(&key, &meta, value)));
            } else {
                slots.push(None);
                pending.push(PendingSlot::Value { idx, key, meta });
            }
        }
        if !pending.is_empty() {
            let mut resolved = stream::iter(pending)
                .map(|item| async move {
                    match item {
                        PendingSlot::Value { idx, key, meta } => {
                            let value = self
                                .load_live_value(tx, &key, &meta, CacheWritePolicy::HintOnly)
                                .await?;
                            Ok::<_, Error>((idx, Some(kv_from_meta(&key, &meta, value))))
                        }
                        PendingSlot::Historical { idx, key } => {
                            let kv = read_historical(
                                tx,
                                &self.cluster.layout,
                                self.cluster.codec,
                                &key,
                                read_revision,
                                fetch_value,
                            )
                            .await?;
                            Ok((idx, kv))
                        }
                    }
                })
                .buffer_unordered(self.config.scan_concurrency);
            while let Some((idx, kv)) = resolved.try_next().await? {
                slots[idx] = kv;
            }
        }
        Ok(slots.into_iter().flatten().collect())
    }

    async fn read_segment(
        &self,
        tx: &Tx,
        mut cursor: Vec<u8>,
        end: Vec<u8>,
        segment_rows: usize,
    ) -> Result<SegmentPage, Error> {
        let mut rows = Vec::new();
        for _ in 0..SEGMENT_MAX_BATCHES {
            let remaining = segment_rows - rows.len();
            if remaining == 0 {
                break;
            }
            let batch = self
                .fetch_latest_batch(tx, (&cursor, &end), self.config.scan_batch.min(remaining))
                .await?;
            match self.decode_rows(&batch, &cursor, &mut rows)? {
                Some(next) => cursor = next,
                None => return Ok(SegmentPage { rows, tail: None }),
            }
        }
        Ok(SegmentPage {
            rows,
            tail: Some((cursor, end)),
        })
    }

    fn decode_rows(
        &self,
        batch: &FdbValues,
        cursor: &[u8],
        out: &mut impl Extend<Row>,
    ) -> Result<Option<Vec<u8>>, Error> {
        for kv in batch.iter() {
            let key = self.cluster.layout.unpack_latest_key(kv.key())?;
            let latest = LatestRecord::decode(kv.value(), &key)?;
            out.extend(Some(Row { key, latest }));
        }
        if !batch.more() {
            return Ok(None);
        }
        let last = batch
            .last()
            .ok_or_else(|| Error::data_loss("empty scan batch with more", cursor))?;
        Ok(Some(continue_key(last.key())))
    }

    async fn fetch_latest_batch(
        &self,
        tx: &Tx,
        bounds: (&[u8], &[u8]),
        batch_size: usize,
    ) -> Result<FdbValues, Error> {
        tx.get_range(
            &RangeOption {
                limit: Some(batch_size),
                mode: StreamingMode::WantAll,
                ..RangeOption::from(bounds)
            },
            1,
            true,
        )
        .await
        .map_err(Error::from)
    }

    fn lookup_page_count(&self, start: &[u8], end: Option<&Bytes>, revision: i64) -> Option<i64> {
        let key = PageCountKey {
            start: Bytes::copy_from_slice(start),
            end: end.cloned(),
            revision,
        };
        let hit = self.page_counts.get(&key);
        record_page_count_lookup(hit.is_some());
        hit
    }

    fn record_page_count(&self, start: Bytes, end: Option<Bytes>, revision: i64, remaining: i64) {
        self.page_counts.insert(
            PageCountKey {
                start,
                end,
                revision,
            },
            remaining,
        );
    }
}
