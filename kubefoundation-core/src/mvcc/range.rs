use std::future::Future;
use std::time::Instant;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::time::{Instant as TokioInstant, timeout_at};

use super::cache::CommitHint;
use super::counter::{counter_target, read_counter};
use super::page_cache::PageCountKey;
use super::value::{
    kv_from_meta, read_kv, read_value_speculative, read_version_value_with_max_chunk,
};
use super::{Mvcc, SCAN_TX_DURATION, SCAN_TX_ROUNDS, drive_with_speculative};
use crate::Error;
use crate::command::{KeySpan, KeyValue, RangeQuery, RangeResult};
use crate::fdb::{FdbValues, RangeOption, StreamingMode, Tx, TxBudget};
use crate::layout::{KeyValueMeta, LatestRecord, Layout, ValueHeader};
use crate::metrics::{
    RangeScanMode, TxOp, record_page_count_lookup, record_range_get_range,
    record_range_historical_read, record_range_scan, record_range_tombstone,
};
use crate::rev::RevisionCodec;
use crate::util::continue_key;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReadSnapshot {
    pub(super) read_revision: i64,
    pub(super) header_revision: i64,
}

#[derive(Clone, Copy)]
pub(super) enum SnapshotSource<'a> {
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
    let (_, end) = layout.value_version_range(key, codec.versionstamp(revision));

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

pub(super) enum WindowStatus {
    Continue(Vec<u8>),
    ReachedLimit(Vec<u8>),
    Exhausted,
}

pub(super) struct CollectWindow {
    pub(super) snapshot: ReadSnapshot,
    counter: Option<i64>,
    pub(super) kvs: Vec<KeyValue>,
    pub(super) status: WindowStatus,
}

pub(super) struct CollectWindowInput<'a> {
    pub(super) bounds: (&'a [u8], &'a [u8]),
    pub(super) snapshot: SnapshotSource<'a>,
    pub(super) limit: Option<i64>,
    pub(super) fetch_value: bool,
    pub(super) deadline: TokioInstant,
    pub(super) max_batches: usize,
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
                    .evict_up_to(key, self.cluster.codec.versionstamp(current));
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
        let source = if revision > 0 {
            SnapshotSource::Historical(revision)
        } else {
            SnapshotSource::Latest
        };
        let (snapshot, count) = self.count_range(begin, stop, source).await?;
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
        let source = if revision > 0 {
            SnapshotSource::Historical(revision)
        } else {
            SnapshotSource::Latest
        };
        let out = self
            .collect_range(begin, stop, source, None, !keys_only)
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
        let count = match known_total {
            Some(total) => {
                if out.rest_cursor.is_none() && out.kvs.len() as i64 != total {
                    return Err(Error::data_loss("range counter mismatch", span.start()));
                }
                total
            }
            None => match out.rest_cursor {
                Some(next) => {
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
        let mode = if known_total.is_some() {
            RangeScanMode::Bounded
        } else {
            RangeScanMode::Unbounded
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
                                deadline: TokioInstant::now() + SCAN_TX_DURATION,
                                max_batches: SCAN_TX_ROUNDS,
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
        let (snapshot, counter) =
            timeout_at(deadline, self.resolve_tx_snapshot(tx, input.snapshot))
                .await
                .map_err(|_| Error::Timeout)??;

        let need_compact = input.snapshot.need_compact();
        if need_compact && snapshot.read_revision < self.cached_compact_revision() {
            return Err(Error::Compacted);
        }

        let effective_limit = match (input.limit, counter) {
            (Some(cap), Some(total)) => Some(cap.min(total)),
            (Some(cap), None) => Some(cap),
            (None, Some(total)) => Some(total),
            (None, None) => None,
        };

        if effective_limit == Some(0) || input.bounds.0 >= input.bounds.1 {
            if need_compact {
                timeout_at(
                    deadline,
                    self.check_compact_revision(tx, snapshot.read_revision),
                )
                .await
                .map_err(|_| Error::Timeout)??;
            }
            return Ok(CollectWindow {
                snapshot,
                counter,
                kvs: Vec::new(),
                status: WindowStatus::Exhausted,
            });
        }

        let mut local_cursor = input.bounds.0.to_vec();
        let mut local_kvs = Vec::new();
        let mut batches = 0usize;

        loop {
            if batches > 0 && (TokioInstant::now() >= deadline || batches >= input.max_batches) {
                return Ok(CollectWindow {
                    snapshot,
                    counter,
                    kvs: local_kvs,
                    status: WindowStatus::Continue(local_cursor),
                });
            }

            let batch_limit = effective_limit.map(|cap| {
                usize::try_from((cap - local_kvs.len() as i64).max(0)).unwrap_or(usize::MAX)
            });

            let page = match timeout_at(
                deadline,
                self.collect_batch(
                    tx,
                    (&local_cursor, input.bounds.1),
                    snapshot.read_revision,
                    need_compact && batches == 0,
                    batch_limit,
                    input.fetch_value,
                ),
            )
            .await
            {
                Ok(Ok(page)) => page,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    if batches == 0 {
                        return Err(Error::Timeout);
                    }
                    return Ok(CollectWindow {
                        snapshot,
                        counter,
                        kvs: local_kvs,
                        status: WindowStatus::Continue(local_cursor),
                    });
                }
            };

            batches += 1;
            local_kvs.extend(page.values);

            match page.outcome {
                WindowStatus::Continue(next) => local_cursor = next,
                WindowStatus::ReachedLimit(next) => {
                    return Ok(CollectWindow {
                        snapshot,
                        counter,
                        kvs: local_kvs,
                        status: WindowStatus::ReachedLimit(next),
                    });
                }
                WindowStatus::Exhausted => {
                    return Ok(CollectWindow {
                        snapshot,
                        counter,
                        kvs: local_kvs,
                        status: WindowStatus::Exhausted,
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
                            TokioInstant::now() + SCAN_TX_DURATION,
                            SCAN_TX_ROUNDS,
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
        deadline: TokioInstant,
        max_batches: usize,
    ) -> Result<CountWindow, Error> {
        let (snapshot, _) = timeout_at(deadline, self.resolve_tx_snapshot(tx, source))
            .await
            .map_err(|_| Error::Timeout)??;

        let need_compact = source.need_compact();
        if need_compact && snapshot.read_revision < self.cached_compact_revision() {
            return Err(Error::Compacted);
        }

        if bounds.0 >= bounds.1 {
            if need_compact {
                timeout_at(
                    deadline,
                    self.check_compact_revision(tx, snapshot.read_revision),
                )
                .await
                .map_err(|_| Error::Timeout)??;
            }
            return Ok(CountWindow {
                snapshot,
                live_count: 0,
                next_cursor: None,
            });
        }

        let mut local_cursor = bounds.0.to_vec();
        let mut local_live = 0i64;
        let mut batches = 0usize;

        loop {
            if batches > 0 && (TokioInstant::now() >= deadline || batches >= max_batches) {
                return Ok(CountWindow {
                    snapshot,
                    live_count: local_live,
                    next_cursor: Some(local_cursor),
                });
            }

            let (batch_live, next_cursor) = match timeout_at(
                deadline,
                self.count_batch(
                    tx,
                    (&local_cursor, bounds.1),
                    snapshot.read_revision,
                    need_compact && batches == 0,
                ),
            )
            .await
            {
                Ok(Ok(page)) => page,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    if batches == 0 {
                        return Err(Error::Timeout);
                    }
                    return Ok(CountWindow {
                        snapshot,
                        live_count: local_live,
                        next_cursor: Some(local_cursor),
                    });
                }
            };

            batches += 1;
            local_live += batch_live;

            match next_cursor {
                Some(next) => local_cursor = next,
                None => {
                    return Ok(CountWindow {
                        snapshot,
                        live_count: local_live,
                        next_cursor: None,
                    });
                }
            }
        }
    }

    async fn resolve_tx_snapshot(
        &self,
        tx: &Tx,
        source: SnapshotSource<'_>,
    ) -> Result<(ReadSnapshot, Option<i64>), Error> {
        match source {
            SnapshotSource::Fixed(snapshot) => Ok((snapshot, None)),
            SnapshotSource::Latest => {
                let rv = tx.get_read_version().await?;
                let current = self.cluster.codec.max_revision(rv);
                Ok((
                    ReadSnapshot {
                        read_revision: current,
                        header_revision: current,
                    },
                    None,
                ))
            }
            SnapshotSource::LatestWithCounter(target) => {
                let (rv, count) = futures::try_join!(
                    async { tx.get_read_version().await.map_err(Error::from) },
                    read_counter(tx, &self.cluster.layout, target),
                )?;
                let current = self.cluster.codec.max_revision(rv);
                Ok((
                    ReadSnapshot {
                        read_revision: current,
                        header_revision: current,
                    },
                    Some(count),
                ))
            }
            SnapshotSource::Historical(requested) => {
                let rv = tx.get_read_version().await?;
                let current = self.cluster.codec.max_revision(rv);
                let read_revision = resolve_read_revision(requested, current, None)?;
                Ok((
                    ReadSnapshot {
                        read_revision,
                        header_revision: current,
                    },
                    None,
                ))
            }
        }
    }

    async fn check_compact_revision(&self, tx: &Tx, read_revision: i64) -> Result<(), Error> {
        let compact = self.refresh_compact_revision(tx, true).await?;
        if read_revision < compact {
            return Err(Error::Compacted);
        }
        Ok(())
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

    async fn fetch_latest_batch(
        &self,
        tx: &Tx,
        bounds: (&[u8], &[u8]),
        read_revision: i64,
        check_compact: bool,
    ) -> Result<FdbValues, Error> {
        let (batch, compact) = futures::try_join!(
            async {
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
            },
            async {
                if check_compact {
                    self.refresh_compact_revision(tx, true).await.map(Some)
                } else {
                    Ok(None)
                }
            },
        )?;
        if let Some(compact) = compact
            && read_revision < compact
        {
            return Err(Error::Compacted);
        }
        Ok(batch)
    }

    async fn collect_batch(
        &self,
        tx: &Tx,
        bounds: (&[u8], &[u8]),
        read_revision: i64,
        check_compact: bool,
        limit: Option<usize>,
        fetch_value: bool,
    ) -> Result<CollectBatch, Error> {
        let batch = self
            .fetch_latest_batch(tx, bounds, read_revision, check_compact)
            .await?;
        let cap = limit.unwrap_or(usize::MAX);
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

        let eager_multichunk = fetch_value && limit.is_none();
        let (selected, last_index) = select_batch_rows(
            candidates,
            cap,
            fetch_value,
            self.config.scan_concurrency,
            |key| async move {
                historical_visible_at(
                    tx,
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
                    let kv = read_kv(tx, &self.cluster.layout, &key, &meta, true).await?;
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
                .buffered(self.config.scan_concurrency)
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

        let outcome = if limit.is_some_and(|cap| values.len() == cap) {
            let idx = last_index.expect("limit reached implies at least one row");
            if idx + 1 < batch.len() {
                WindowStatus::ReachedLimit(batch[idx + 1].key().to_vec())
            } else if batch.more() {
                WindowStatus::ReachedLimit(continue_key(batch[idx].key()).to_vec())
            } else {
                WindowStatus::Exhausted
            }
        } else if batch.more() {
            let last = batch
                .last()
                .ok_or_else(|| Error::data_loss("empty scan batch with more", bounds.0))?;
            WindowStatus::Continue(continue_key(last.key()).to_vec())
        } else {
            WindowStatus::Exhausted
        };

        Ok(CollectBatch { values, outcome })
    }

    async fn count_batch(
        &self,
        tx: &Tx,
        bounds: (&[u8], &[u8]),
        read_revision: i64,
        check_compact: bool,
    ) -> Result<(i64, Option<Vec<u8>>), Error> {
        let batch = self
            .fetch_latest_batch(tx, bounds, read_revision, check_compact)
            .await?;
        let mut live_count = 0i64;
        let mut historical_keys = Vec::new();
        for index in 0..batch.len() {
            let key = self.cluster.layout.unpack_latest_key(batch[index].key())?;
            let latest = LatestRecord::decode(batch[index].value(), &key)?;
            let latest_rev = self.cluster.codec.to_revision(latest.mod_commit);
            if latest_rev <= read_revision {
                if latest.is_tombstone() {
                    record_range_tombstone();
                    self.cache.evict_up_to(&key, latest.mod_commit);
                } else {
                    live_count += 1;
                }
            } else {
                if latest.is_tombstone() {
                    record_range_tombstone();
                    self.cache.evict_up_to(&key, latest.mod_commit);
                }
                historical_keys.push(key);
            }
        }
        if !historical_keys.is_empty() {
            let mut resolved = stream::iter(historical_keys)
                .map(|key| async move {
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
                .buffered(self.config.scan_concurrency);
            while let Some(found) = resolved.try_next().await? {
                if found.is_some() {
                    live_count += 1;
                }
            }
        }

        let next_cursor = if batch.more() {
            let last = batch
                .last()
                .ok_or_else(|| Error::data_loss("empty scan batch with more", bounds.0))?;
            Some(continue_key(last.key()).to_vec())
        } else {
            None
        };
        Ok((live_count, next_cursor))
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(super) async fn collect_tx_for_test(
        &self,
        tx: &Tx,
        input: CollectWindowInput<'_>,
    ) -> Result<CollectWindow, Error> {
        self.collect_tx_window(tx, input).await
    }
}
