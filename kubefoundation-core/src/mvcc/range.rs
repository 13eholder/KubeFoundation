use std::collections::VecDeque;

use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use tokio::time::{Instant, timeout_at};

use super::cache::CacheWritePolicy;
use super::counter::{counter_target, read_counter};
use super::page_cache::PageCountKey;
use super::value::race_prefetch;
use super::{AuxFuture, Mvcc, RowValueMode, race_aux};
use crate::Error;
use crate::command::{KeySpan, KeyValue, RangeQuery, RangeResult};
use crate::fdb::{FdbValues, RangeOption, StreamingMode, Tx, TxBudget};
use crate::layout::LatestRecord;
use crate::metrics::{
    RangeScanMode, TxOp, record_page_count_lookup, record_range_get_range, record_range_scan,
    record_range_split, record_range_tombstone,
};
use crate::util::continue_key;

const SPLIT_CHUNK_BYTES: i64 = 512 * 1024;
const SPLIT_CONCURRENCY: usize = 12;
const EST_ROWS_PER_SPLIT: usize = 1500;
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
    fn need_compact(self) -> bool {
        matches!(self, Self::Historical(_) | Self::Fixed(_))
    }

    fn fixed_revision(self) -> Option<i64> {
        match self {
            Self::Historical(rev) => Some(rev),
            Self::Fixed(snapshot) => Some(snapshot.read_revision),
            Self::Latest => None,
        }
    }
}

fn span_source(revision: i64) -> SnapshotSource {
    if revision > 0 {
        SnapshotSource::Historical(revision)
    } else {
        SnapshotSource::Latest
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

trait Sink: Default + Send {
    fn push(&mut self, kv: KeyValue);
    fn count(&self) -> usize;
    fn append(&mut self, other: Self);
}

impl Sink for Vec<KeyValue> {
    fn push(&mut self, kv: KeyValue) {
        Vec::push(self, kv);
    }

    fn count(&self) -> usize {
        self.len()
    }

    fn append(&mut self, other: Self) {
        self.extend(other);
    }
}

#[derive(Default)]
struct LiveCount(usize);

impl Sink for LiveCount {
    fn push(&mut self, _kv: KeyValue) {
        self.0 += 1;
    }

    fn count(&self) -> usize {
        self.0
    }

    fn append(&mut self, other: Self) {
        self.0 += other.0;
    }
}

struct Row {
    key: Bytes,
    latest: LatestRecord,
}

struct ScanArgs<'a> {
    bounds: (&'a [u8], &'a [u8]),
    source: SnapshotSource,
    counter: Option<&'a [u8]>,
    limit: Option<usize>,
    fetch_value: bool,
}

enum WindowEnd {
    Continue(Vec<u8>),
    Full(Vec<u8>),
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
    rest: Option<Vec<u8>>,
}

struct SegmentPage {
    rows: Vec<Row>,
    tail: Option<(Vec<u8>, Vec<u8>)>,
}

enum FeedNext<'a> {
    Undecided(Vec<u8>),
    Sequential(Vec<u8>),
    Segments {
        stream: BoxStream<'a, Result<SegmentPage, Error>>,
        remaining: usize,
        tail: Option<(Vec<u8>, Vec<u8>)>,
    },
    Done,
}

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
        stop: &'a [u8],
        first: Option<FdbValues>,
    ) -> Result<Self, Error> {
        let mut feed = Self {
            mvcc,
            tx,
            stop,
            rows: VecDeque::new(),
            next: FeedNext::Done,
        };
        if let Some(batch) = first {
            feed.next = mvcc
                .decode_rows(&batch, &mut feed.rows)?
                .map_or(FeedNext::Done, FeedNext::Undecided);
        }
        Ok(feed)
    }

    async fn fill(&mut self, remaining: Option<usize>) -> Result<(), Error> {
        while self.rows.is_empty() {
            match std::mem::replace(&mut self.next, FeedNext::Done) {
                FeedNext::Done => return Ok(()),
                FeedNext::Undecided(cursor) => {
                    self.next =
                        Self::plan(self.mvcc, self.tx, self.stop, cursor, remaining).await?;
                }
                FeedNext::Sequential(cursor) => {
                    let batch = self
                        .mvcc
                        .fetch_latest_batch(self.tx, (&cursor, self.stop))
                        .await?;
                    self.next = self
                        .mvcc
                        .decode_rows(&batch, &mut self.rows)?
                        .map_or(FeedNext::Done, FeedNext::Sequential);
                }
                FeedNext::Segments {
                    mut stream,
                    remaining,
                    tail,
                } => {
                    let next_tail = if let Some((cur, end)) = tail {
                        let batch = self.mvcc.fetch_latest_batch(self.tx, (&cur, &end)).await?;
                        self.mvcc
                            .decode_rows(&batch, &mut self.rows)?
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
        mvcc: &'a Mvcc,
        tx: &'a Tx,
        stop: &[u8],
        cursor: Vec<u8>,
        remaining_limit: Option<usize>,
    ) -> Result<FeedNext<'a>, Error> {
        if remaining_limit.is_some_and(|rem| rem <= mvcc.config.scan_batch) {
            return Ok(FeedNext::Sequential(cursor));
        }
        let subranges = split_subranges(tx, (&cursor, stop)).await?;
        if subranges.len() <= 1 {
            return Ok(FeedNext::Sequential(cursor));
        }
        let remaining = subranges.len();
        let prefetch = match remaining_limit {
            None => SPLIT_CONCURRENCY,
            Some(rem) => rem.div_ceil(EST_ROWS_PER_SPLIT).clamp(2, SPLIT_CONCURRENCY),
        }
        .min(remaining);
        Ok(FeedNext::Segments {
            stream: stream::iter(subranges)
                .map(move |(begin, end)| mvcc.read_segment(tx, begin, end))
                .buffered(prefetch)
                .boxed(),
            remaining,
            tail: None,
        })
    }

    fn is_exhausted(&self) -> bool {
        self.rows.is_empty() && matches!(self.next, FeedNext::Done)
    }

    fn take_group(
        &mut self,
        read_revision: i64,
        cap: Option<usize>,
        max_rows: usize,
    ) -> (Vec<Row>, usize) {
        let codec = self.mvcc.cluster.codec;
        let mut group = Vec::new();
        let mut candidates = 0usize;
        let mut confirmed_live = 0usize;
        while let Some(row) = self.rows.front() {
            if group.len() >= max_rows || cap.is_some_and(|cap| candidates >= cap) {
                break;
            }
            let latest_rev = codec.to_revision(row.latest.mod_commit);
            let is_tombstone = row.latest.is_tombstone();
            let hidden = is_tombstone && latest_rev <= read_revision;
            if !hidden {
                candidates += 1;
                if latest_rev <= read_revision {
                    confirmed_live += 1;
                }
            }
            group.push(self.rows.pop_front().expect("front row exists"));
        }
        (group, confirmed_live)
    }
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
        let mut prefetch = if revision == 0 {
            self.prefetch_live(tx, key)
        } else {
            None
        };
        let ((), rv, latest_raw, compact) = race_prefetch(
            async {
                futures::try_join!(
                    self.fence_read(tx),
                    async { tx.get_read_version().await.map_err(Error::from) },
                    async {
                        tx.get(&self.cluster.layout.pack_latest_key(key), true)
                            .await
                            .map_err(Error::from)
                    },
                    async {
                        if revision > 0 {
                            self.refresh_compact_revision(tx, true).await.map(Some)
                        } else {
                            Ok(None)
                        }
                    },
                )
            },
            &mut prefetch,
        )
        .await?;
        let current = self.cluster.codec.max_revision(rv);
        let read_revision = resolve_read_revision(revision, current, compact)?;
        let kv = match latest_raw {
            None => {
                self.cache
                    .evict_up_to(key, self.cluster.codec.to_commit(current));
                None
            }
            Some(raw) => {
                let latest = LatestRecord::decode(&raw, key)?;
                self.resolve_row(
                    tx,
                    key,
                    &latest,
                    read_revision,
                    RowValueMode::Values(CacheWritePolicy::FillValue),
                    prefetch,
                )
                .await?
            }
        };
        Ok(RangeResult {
            count: i64::from(kv.is_some()),
            kvs: kv.into_iter().collect(),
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
        let out = self
            .scan::<LiveCount>(begin, stop, span_source(revision), None, None, false)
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
        let ((), rv, count) = self
            .cluster
            .db
            .read(
                TxOp::RangeCounter,
                TxBudget::Op,
                &(self, target),
                |tx, &(mvcc, target)| {
                    Box::pin(async move {
                        futures::try_join!(
                            mvcc.fence_read(tx),
                            async { tx.get_read_version().await.map_err(Error::from) },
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
            .scan::<Vec<KeyValue>>(begin, stop, span_source(revision), None, None, !keys_only)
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

        let (source, counter, cached_total) = if revision > 0 {
            let hit = self.lookup_page_count(span.start(), end.as_ref(), revision);
            (SnapshotSource::Historical(revision), None, hit)
        } else {
            (SnapshotSource::Latest, counter_target(span, 0), None)
        };

        let cap = cached_total.map_or(limit, |total| limit.min(total));
        let out = self
            .scan::<Vec<KeyValue>>(
                begin,
                stop.clone(),
                source,
                counter,
                Some(usize::try_from(cap).unwrap_or(usize::MAX)),
                !keys_only,
            )
            .await?;
        let taken = out.rows.len() as i64;

        let known_total = cached_total.or(out.known_total);
        let mut did_tail_count = false;
        let count = match known_total {
            Some(total) => {
                if out.rest.is_none() && taken != total {
                    return Err(Error::data_loss("range counter mismatch", span.start()));
                }
                total
            }
            None => match out.rest {
                Some(next) => {
                    did_tail_count = true;
                    let tail = self
                        .scan::<LiveCount>(
                            next,
                            stop,
                            SnapshotSource::Fixed(out.snapshot),
                            None,
                            None,
                            false,
                        )
                        .await?;
                    taken + tail.rows.0 as i64
                }
                None => taken,
            },
        };

        let more = count > taken;
        if more && let Some(last) = out.rows.last() {
            self.record_page_count(
                continue_key(&last.key),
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

    async fn scan<S: Sink>(
        &self,
        mut cursor: Vec<u8>,
        stop: Vec<u8>,
        mut source: SnapshotSource,
        mut counter: Option<&[u8]>,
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
                counter,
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
            if let Some(total) = window.counter {
                known_total = Some(total);
                limit = limit.map(|cap| cap.min(usize::try_from(total).unwrap_or(0)));
            }
            limit = limit.map(|cap| cap.saturating_sub(window.rows.count()));
            rows.append(window.rows);
            match window.end {
                WindowEnd::Continue(next) => {
                    cursor = next;
                    source = SnapshotSource::Fixed(window.snapshot);
                    counter = None;
                }
                WindowEnd::Full(next) => {
                    return Ok(ScanOut {
                        snapshot: window.snapshot,
                        known_total,
                        rows,
                        rest: Some(next),
                    });
                }
                WindowEnd::Exhausted => {
                    return Ok(ScanOut {
                        snapshot: window.snapshot,
                        known_total,
                        rows,
                        rest: None,
                    });
                }
            }
        }
    }

    async fn scan_window<S: Sink>(&self, tx: &Tx, args: &ScanArgs<'_>) -> Result<Window<S>, Error> {
        let deadline = Instant::now() + self.scan_window_budget();
        let (snapshot, counter, first) = self.open_window(tx, args).await?;
        let limit = match (args.limit, counter) {
            (Some(cap), Some(total)) => Some(cap.min(usize::try_from(total).unwrap_or(0))),
            (Some(cap), None) => Some(cap),
            (None, Some(total)) => Some(usize::try_from(total).unwrap_or(0)),
            (None, None) => None,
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

        let mut feed = RowFeed::new(self, tx, args.bounds.1, first)?;
        let mut cursor = args.bounds.0.to_vec();
        let mut consumed = false;
        loop {
            if consumed && Instant::now() >= deadline {
                return Ok(window(rows, WindowEnd::Continue(cursor)));
            }
            let remaining = limit.map(|cap| cap - rows.count());
            if feed.rows.is_empty() {
                let filled = if consumed {
                    timeout_at(deadline, feed.fill(remaining)).await.ok()
                } else {
                    Some(feed.fill(remaining).await)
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
            let remaining_after = remaining.map(|rem| rem.saturating_sub(confirmed_live));
            let hit_limit = {
                let mut prefetch =
                    (feed.rows.is_empty() && remaining_after != Some(0) && !feed.is_exhausted())
                        .then(|| AuxFuture::new(feed.fill(remaining_after)));
                let resolve =
                    self.resolve_group(tx, group, snapshot.read_revision, args.fetch_value);
                let resolved = if consumed {
                    match timeout_at(deadline, race_aux(resolve, prefetch.as_mut())).await {
                        Ok(res) => res?,
                        Err(_) => return Ok(window(rows, WindowEnd::Continue(cursor))),
                    }
                } else {
                    race_aux(resolve, prefetch.as_mut()).await?
                };
                let mut last = None;
                for (key, kv) in resolved {
                    if let Some(kv) = kv {
                        rows.push(kv);
                    }
                    last = Some(key);
                }
                if let Some(last) = last {
                    cursor = continue_key(&self.cluster.layout.pack_latest_key(&last)).to_vec();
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
                    WindowEnd::Full(cursor)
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
        let mut first_aux = (args.limit != Some(0) && args.bounds.0 < args.bounds.1)
            .then(|| AuxFuture::new(self.fetch_latest_batch(tx, args.bounds)));
        let ((), rv, counter, compact) = race_aux(
            async {
                futures::try_join!(
                    async {
                        if matches!(args.source, SnapshotSource::Fixed(_)) {
                            Ok(())
                        } else {
                            self.fence_read(tx).await
                        }
                    },
                    async {
                        if matches!(args.source, SnapshotSource::Fixed(_)) {
                            Ok(None)
                        } else {
                            tx.get_read_version().await.map(Some).map_err(Error::from)
                        }
                    },
                    async {
                        match args.counter {
                            Some(target) => read_counter(tx, &self.cluster.layout, target)
                                .await
                                .map(Some),
                            None => Ok(None),
                        }
                    },
                    async {
                        if args.source.need_compact() {
                            self.refresh_compact_revision(tx, true).await.map(Some)
                        } else {
                            Ok(None)
                        }
                    },
                )
            },
            first_aux.as_mut(),
        )
        .await?;
        let snapshot = self.resolve_snapshot(args.source, rv, compact)?;
        let first = match first_aux {
            Some(mut aux) if counter != Some(0) => Some(aux.finish().await?),
            _ => None,
        };
        Ok((snapshot, counter, first))
    }

    fn resolve_snapshot(
        &self,
        source: SnapshotSource,
        rv: Option<i64>,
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
            SnapshotSource::Latest => {
                let current = self
                    .cluster
                    .codec
                    .max_revision(rv.expect("latest snapshot requires read version"));
                Ok(ReadSnapshot {
                    read_revision: current,
                    header_revision: current,
                })
            }
            SnapshotSource::Historical(requested) => {
                let current = self
                    .cluster
                    .codec
                    .max_revision(rv.expect("historical snapshot requires read version"));
                Ok(ReadSnapshot {
                    read_revision: resolve_read_revision(requested, current, compact)?,
                    header_revision: current,
                })
            }
        }
    }

    async fn resolve_group(
        &self,
        tx: &Tx,
        group: Vec<Row>,
        read_revision: i64,
        fetch_value: bool,
    ) -> Result<Vec<(Bytes, Option<KeyValue>)>, Error> {
        let mode = if fetch_value {
            RowValueMode::Values(CacheWritePolicy::HintOnly)
        } else {
            RowValueMode::KeysOnly
        };
        stream::iter(group)
            .map(|row| async move {
                if row.latest.is_tombstone() {
                    record_range_tombstone();
                }
                let kv = self
                    .resolve_row(tx, &row.key, &row.latest, read_revision, mode, None)
                    .await?;
                Ok::<_, Error>((row.key, kv))
            })
            .buffered(self.config.scan_concurrency)
            .try_collect()
            .await
    }

    async fn read_segment(
        &self,
        tx: &Tx,
        mut cursor: Vec<u8>,
        end: Vec<u8>,
    ) -> Result<SegmentPage, Error> {
        let mut rows = Vec::new();
        for _ in 0..SEGMENT_MAX_BATCHES {
            let batch = self.fetch_latest_batch(tx, (&cursor, &end)).await?;
            match self.decode_rows(&batch, &mut rows)? {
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
            .ok_or_else(|| Error::data_loss("empty scan batch with more", b""))?;
        Ok(Some(continue_key(last.key()).to_vec()))
    }

    async fn fetch_latest_batch(
        &self,
        tx: &Tx,
        bounds: (&[u8], &[u8]),
    ) -> Result<FdbValues, Error> {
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
}
