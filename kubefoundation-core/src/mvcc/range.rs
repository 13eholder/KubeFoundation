use std::time::Instant;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::time::{Instant as TokioInstant, timeout_at};

use super::counter::{counter_target, read_counter};
use super::page_cache::PageCountKey;
use super::value::{kv_from_meta, read_kv};
use super::{Mvcc, SCAN_TX_DURATION, SCAN_TX_ROUNDS};
use crate::Error;
use crate::command::{KeySpan, KeyValue, RangeQuery, RangeResult};
use crate::fdb::{KeySelector, RangeOption, StreamingMode, Tx, TxBudget};
use crate::layout::{KeyValueMeta, LatestRecord, Layout, VALUE_HEADER_LEN, ValueHeader};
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

enum VisibleRecord {
    Meta(KeyValueMeta),
    Ready(KeyValue),
}

async fn historical_visible_at(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    revision: i64,
    fetch_value: bool,
) -> Result<Option<VisibleRecord>, Error> {
    record_range_historical_read();
    let (begin, _) = layout.value_range(key);
    let (_, end) = layout.value_version_range(key, codec.versionstamp(revision));

    let selected = tx.get_key(&KeySelector::last_less_than(end), true).await?;
    if selected.as_ref() < begin.as_slice() {
        return Ok(None);
    }

    let (_, commit, _) = layout.unpack_value_key(selected.as_ref())?;
    let raw = tx
        .get(&layout.pack_value_key(key, commit, 0), true)
        .await?
        .ok_or_else(|| Error::data_loss("missing chunk0", key))?;

    let (header, _) = ValueHeader::decode_chunk0(&raw, key)?;
    let Some(meta) = header.view(commit, codec.to_revision(commit)) else {
        return Ok(None);
    };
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
    if meta.chunks == 1 {
        let value = Bytes::from_owner(raw).slice(VALUE_HEADER_LEN..);
        return Ok(Some(VisibleRecord::Ready(kv_from_meta(key, &meta, value))));
    }
    Ok(Some(VisibleRecord::Meta(meta)))
}

async fn visible_at(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    latest: &LatestRecord,
    revision: i64,
    fetch_value: bool,
) -> Result<Option<VisibleRecord>, Error> {
    let latest_rev = codec.to_revision(latest.mod_commit);
    if latest_rev <= revision {
        Ok(latest.view(latest_rev).map(VisibleRecord::Meta))
    } else {
        historical_visible_at(tx, layout, codec, key, revision, fetch_value).await
    }
}

async fn materialize_visible(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    visible: VisibleRecord,
    fetch_value: bool,
) -> Result<KeyValue, Error> {
    match visible {
        VisibleRecord::Ready(kv) => Ok(kv),
        VisibleRecord::Meta(meta) => read_kv(tx, layout, key, &meta, fetch_value).await,
    }
}

struct BatchPage {
    values: Vec<KeyValue>,
    live_count: i64,
    next_cursor: Option<Vec<u8>>,
    truncated: bool,
}

pub(super) enum TxAttemptStatus {
    Done,
    Exhausted,
    Continue(Vec<u8>),
}

pub(super) struct AttemptDelta {
    pub(super) snapshot: ReadSnapshot,
    known_total: Option<i64>,
    pub(super) values: Vec<KeyValue>,
    live_count: i64,
    pub(super) status: TxAttemptStatus,
}

struct BatchInput<'a> {
    bounds: (&'a [u8], &'a [u8]),
    read_revision: i64,
    check_compact: bool,
    remaining: i64,
    stop_at_limit: bool,
}

struct ScanState {
    cursor: Vec<u8>,
    snapshot: Option<ReadSnapshot>,
    known_total: Option<i64>,
    kvs: Vec<KeyValue>,
    live_count: i64,
}

impl ScanState {
    fn new(cursor: Vec<u8>, known_total: Option<i64>) -> Self {
        Self {
            cursor,
            snapshot: None,
            known_total,
            kvs: Vec::new(),
            live_count: 0,
        }
    }

    fn absorb(&mut self, delta: AttemptDelta) -> TxAttemptStatus {
        self.snapshot = Some(delta.snapshot);
        self.known_total = delta.known_total;
        self.live_count += delta.live_count;
        self.kvs.extend(delta.values);
        delta.status
    }
}

#[derive(Clone, Copy)]
enum ScanKind {
    List { limit: i64, keys_only: bool },
    Count,
}

impl ScanKind {
    fn list_limit(self) -> Option<i64> {
        match self {
            Self::List { limit, .. } if limit > 0 => Some(limit),
            Self::List { .. } | Self::Count => None,
        }
    }

    fn fetch_value(self) -> bool {
        matches!(
            self,
            Self::List {
                keys_only: false,
                ..
            }
        )
    }
}

struct RangeScan<'a> {
    mvcc: &'a Mvcc,
    span: &'a KeySpan,
    revision: i64,
    kind: ScanKind,
    counter_target: Option<&'a [u8]>,
    initial_cursor: Vec<u8>,
    stop: Vec<u8>,
}

impl<'a> RangeScan<'a> {
    fn new(mvcc: &'a Mvcc, span: &'a KeySpan, revision: i64, kind: ScanKind) -> Self {
        let counter_target = match kind {
            ScanKind::List { .. } => counter_target(span, revision),
            ScanKind::Count => None,
        };
        let end = span.end();
        let (initial_cursor, stop) = mvcc
            .cluster
            .layout
            .latest_range(span.start(), end.as_deref());
        Self {
            mvcc,
            span,
            revision,
            kind,
            counter_target,
            initial_cursor,
            stop,
        }
    }

    async fn run(&self) -> Result<RangeResult, Error> {
        let started = Instant::now();
        let cached_count = if self.revision > 0 && self.kind.list_limit().is_some() {
            let key = PageCountKey {
                start: Bytes::copy_from_slice(self.span.start()),
                end: self.span.end(),
                revision: self.revision,
            };
            let hit = self
                .mvcc
                .page_counts
                .lock()
                .expect("page count cache poisoned")
                .get(&key);
            record_page_count_lookup(hit.is_some());
            hit
        } else {
            None
        };

        let mut state = ScanState::new(self.initial_cursor.clone(), cached_count);

        loop {
            let delta = self
                .mvcc
                .cluster
                .db
                .read(
                    TxOp::Range,
                    TxBudget::Op,
                    &(self, &state),
                    |tx, &(scan, state)| {
                        Box::pin(scan.read_tx_attempt(
                            tx,
                            state,
                            TokioInstant::now() + SCAN_TX_DURATION,
                            SCAN_TX_ROUNDS,
                        ))
                    },
                )
                .await?;

            match state.absorb(delta) {
                TxAttemptStatus::Continue(next) => state.cursor = next,
                TxAttemptStatus::Done => break,
                TxAttemptStatus::Exhausted => {
                    if let Some(total) = state.known_total
                        && state.live_count != total
                    {
                        return Err(Error::data_loss(
                            "range counter mismatch",
                            self.span.start(),
                        ));
                    }
                    break;
                }
            }
        }

        let snapshot = state
            .snapshot
            .expect("range_scan completes at least one attempt");
        let count = state.known_total.unwrap_or(state.live_count);
        let more = self.kind.list_limit().is_some() && count > state.kvs.len() as i64;
        if more && let Some(last) = state.kvs.last() {
            self.mvcc.record_page_count(
                continue_key(&last.key),
                self.span.end(),
                snapshot.read_revision,
                count - state.kvs.len() as i64,
            );
        }
        let mode = if self.kind.list_limit().is_some() && state.known_total.is_some() {
            RangeScanMode::Bounded
        } else {
            RangeScanMode::Unbounded
        };
        record_range_scan(mode, started.elapsed());
        Ok(RangeResult {
            kvs: state.kvs,
            more,
            count,
            revision: snapshot.header_revision,
        })
    }

    async fn read_tx_attempt(
        &self,
        tx: &Tx,
        state: &ScanState,
        deadline: TokioInstant,
        max_batches: usize,
    ) -> Result<AttemptDelta, Error> {
        let bounds = (state.cursor.as_slice(), self.stop.as_slice());
        let snapshot_on_entry = state.snapshot;
        let known_total_on_entry = state.known_total;
        let outer_kvs_len = state.kvs.len() as i64;

        let (snapshot, known_total) = timeout_at(deadline, async {
            match snapshot_on_entry {
                Some(fixed) => Ok::<_, Error>((fixed, known_total_on_entry)),
                None => match self.counter_target {
                    Some(target) => {
                        let (rv, count) = futures::try_join!(
                            async { tx.get_read_version().await.map_err(Error::from) },
                            read_counter(tx, &self.mvcc.cluster.layout, target),
                        )?;
                        let current = self.mvcc.cluster.codec.max_revision(rv);
                        Ok((
                            ReadSnapshot {
                                read_revision: current,
                                header_revision: current,
                            },
                            Some(count),
                        ))
                    }
                    None => {
                        let resolved = self.mvcc.resolve_snapshot(tx, self.revision).await?;
                        Ok((resolved, known_total_on_entry))
                    }
                },
            }
        })
        .await
        .map_err(|_| Error::Timeout)??;

        let read_revision = snapshot.read_revision;
        let need_compact = self.revision > 0 || snapshot_on_entry.is_some();
        if need_compact && read_revision < self.mvcc.cached_compact_revision() {
            return Err(Error::Compacted);
        }

        let target_live = match self.kind {
            ScanKind::Count => None,
            ScanKind::List { limit, .. } => {
                known_total.map(|total| if limit > 0 { limit.min(total) } else { total })
            }
        };

        if target_live == Some(0) {
            return Ok(AttemptDelta {
                snapshot,
                known_total,
                values: Vec::new(),
                live_count: 0,
                status: TxAttemptStatus::Done,
            });
        }

        if bounds.0 >= bounds.1 {
            if need_compact {
                timeout_at(
                    deadline,
                    self.mvcc.check_compact_revision(tx, read_revision),
                )
                .await
                .map_err(|_| Error::Timeout)??;
            }
            return Ok(AttemptDelta {
                snapshot,
                known_total,
                values: Vec::new(),
                live_count: 0,
                status: TxAttemptStatus::Exhausted,
            });
        }

        let mut local_cursor = bounds.0.to_vec();
        let mut local_kvs = Vec::new();
        let mut local_live = 0i64;
        let mut batches = 0usize;

        loop {
            if batches > 0 && (TokioInstant::now() >= deadline || batches >= max_batches) {
                return Ok(AttemptDelta {
                    snapshot,
                    known_total,
                    values: local_kvs,
                    live_count: local_live,
                    status: TxAttemptStatus::Continue(local_cursor),
                });
            }

            let collected_kvs = outer_kvs_len + local_kvs.len() as i64;
            let batch_remaining = match self.kind {
                ScanKind::Count => 0,
                ScanKind::List { .. } => {
                    if let Some(target) = target_live {
                        target.saturating_sub(collected_kvs)
                    } else if let Some(limit) = self.kind.list_limit() {
                        (limit - collected_kvs).max(0)
                    } else {
                        i64::MAX
                    }
                }
            };

            let page = match timeout_at(
                deadline,
                self.mvcc.read_batch(
                    tx,
                    BatchInput {
                        bounds: (&local_cursor, bounds.1),
                        read_revision,
                        check_compact: need_compact && batches == 0,
                        remaining: batch_remaining,
                        stop_at_limit: target_live.is_some(),
                    },
                    self.kind.fetch_value(),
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
                    return Ok(AttemptDelta {
                        snapshot,
                        known_total,
                        values: local_kvs,
                        live_count: local_live,
                        status: TxAttemptStatus::Continue(local_cursor),
                    });
                }
            };

            batches += 1;
            local_live += page.live_count;
            local_kvs.extend(page.values);

            if page.truncated
                || target_live
                    .is_some_and(|target| outer_kvs_len + local_kvs.len() as i64 >= target)
            {
                return Ok(AttemptDelta {
                    snapshot,
                    known_total,
                    values: local_kvs,
                    live_count: local_live,
                    status: TxAttemptStatus::Done,
                });
            }

            match page.next_cursor {
                Some(next) => local_cursor = next,
                None => {
                    return Ok(AttemptDelta {
                        snapshot,
                        known_total,
                        values: local_kvs,
                        live_count: local_live,
                        status: TxAttemptStatus::Exhausted,
                    });
                }
            }
        }
    }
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
            RangeQuery::Count { span, revision } => {
                if let Some(target) = counter_target(&span, revision) {
                    let started = Instant::now();
                    let res = self.range_fast_count(target).await;
                    if res.is_ok() {
                        record_range_scan(RangeScanMode::FastCount, started.elapsed());
                    }
                    return res;
                }
                RangeScan::new(self, &span, revision, ScanKind::Count)
                    .run()
                    .await
            }
            RangeQuery::List {
                span,
                revision,
                limit,
                keys_only,
            } => {
                RangeScan::new(self, &span, revision, ScanKind::List { limit, keys_only })
                    .run()
                    .await
            }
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
        let (rv, latest_raw, compact) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            async { tx.get(&latest_key, true).await.map_err(Error::from) },
            async {
                if need_compact {
                    self.refresh_compact_revision(tx, true).await.map(Some)
                } else {
                    Ok(None)
                }
            },
        )?;
        let current = self.cluster.codec.max_revision(rv);
        let read_revision = resolve_read_revision(revision, current, compact)?;
        let visible = match latest_raw {
            Some(raw) => {
                let latest = LatestRecord::decode(&raw, key)?;
                visible_at(
                    tx,
                    &self.cluster.layout,
                    self.cluster.codec,
                    key,
                    &latest,
                    read_revision,
                    true,
                )
                .await?
            }
            None => None,
        };
        let kvs = match visible {
            Some(visible) => {
                vec![materialize_visible(tx, &self.cluster.layout, key, visible, true).await?]
            }
            None => Vec::new(),
        };
        Ok(RangeResult {
            count: i64::from(!kvs.is_empty()),
            kvs,
            more: false,
            revision: current,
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
            kvs: vec![],
            more: false,
            count,
            revision: self.cluster.codec.max_revision(rv),
        })
    }

    async fn resolve_snapshot(&self, tx: &Tx, revision: i64) -> Result<ReadSnapshot, Error> {
        let rv = tx.get_read_version().await?;
        let current = self.cluster.codec.max_revision(rv);
        let read_revision = resolve_read_revision(revision, current, None)?;
        Ok(ReadSnapshot {
            read_revision,
            header_revision: current,
        })
    }

    async fn check_compact_revision(&self, tx: &Tx, read_revision: i64) -> Result<(), Error> {
        let compact = self.refresh_compact_revision(tx, true).await?;
        if read_revision < compact {
            return Err(Error::Compacted);
        }
        Ok(())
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

    async fn read_batch(
        &self,
        tx: &Tx,
        input: BatchInput<'_>,
        fetch_value: bool,
    ) -> Result<BatchPage, Error> {
        let BatchInput {
            bounds,
            read_revision,
            check_compact,
            remaining,
            stop_at_limit,
        } = input;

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
        let prefetch_value = fetch_value && remaining > 0;
        let visible = stream::iter(0..batch.len())
            .map(|index| {
                let batch = &batch;
                async move {
                    let key = self.cluster.layout.unpack_latest_key(batch[index].key())?;
                    let latest = LatestRecord::decode(batch[index].value(), &key)?;
                    if latest.is_tombstone() {
                        record_range_tombstone();
                    }
                    let visible = visible_at(
                        tx,
                        &self.cluster.layout,
                        self.cluster.codec,
                        &key,
                        &latest,
                        read_revision,
                        prefetch_value,
                    )
                    .await?;
                    Ok::<_, Error>(visible.map(|visible| (key, visible)))
                }
            })
            .buffered(self.config.scan_concurrency)
            .try_filter_map(|visible| std::future::ready(Ok(visible)));

        let mut values = Vec::new();
        let mut live_count = 0;
        let mut truncated = false;

        if remaining == 0 {
            let mut visible = std::pin::pin!(visible);
            while visible.try_next().await?.is_some() {
                live_count += 1;
            }
        } else {
            let rows = visible
                .enumerate()
                .map(|(index, result)| async move {
                    let (key, visible) = result?;
                    if index as i64 >= remaining {
                        return Ok::<_, Error>(None);
                    }
                    let kv =
                        materialize_visible(tx, &self.cluster.layout, &key, visible, fetch_value)
                            .await?;
                    Ok(Some(kv))
                })
                .buffered(self.config.scan_concurrency);
            let mut rows = std::pin::pin!(rows);
            while let Some(value) = rows.try_next().await? {
                live_count += 1;
                if let Some(value) = value {
                    values.push(value);
                    if stop_at_limit && values.len() as i64 >= remaining {
                        truncated = true;
                        break;
                    }
                }
            }
        }

        let next_cursor = if truncated {
            None
        } else if batch.more() {
            let last = batch
                .last()
                .ok_or_else(|| Error::data_loss("empty scan batch with more", bounds.0))?;
            Some(continue_key(last.key()).to_vec())
        } else {
            None
        };

        Ok(BatchPage {
            values,
            live_count,
            next_cursor,
            truncated,
        })
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
pub(super) struct AttemptInput<'a> {
    pub(super) span: &'a KeySpan,
    pub(super) revision: i64,
    pub(super) limit: i64,
    pub(super) keys_only: bool,
    pub(super) bounds: (&'a [u8], &'a [u8]),
    pub(super) snapshot_on_entry: Option<ReadSnapshot>,
    pub(super) known_total_on_entry: Option<i64>,
    pub(super) counter_target: Option<&'a [u8]>,
    pub(super) outer_kvs_len: i64,
    pub(super) deadline: TokioInstant,
    pub(super) max_batches: usize,
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(super) async fn read_tx_for_test(
        &self,
        tx: &Tx,
        input: AttemptInput<'_>,
    ) -> Result<AttemptDelta, Error> {
        let scan = RangeScan {
            mvcc: self,
            span: input.span,
            revision: input.revision,
            kind: ScanKind::List {
                limit: input.limit,
                keys_only: input.keys_only,
            },
            counter_target: input.counter_target,
            initial_cursor: input.bounds.0.to_vec(),
            stop: input.bounds.1.to_vec(),
        };
        let state = ScanState {
            cursor: input.bounds.0.to_vec(),
            snapshot: input.snapshot_on_entry,
            known_total: input.known_total_on_entry,
            kvs: vec![
                KeyValue {
                    key: Bytes::new(),
                    create_revision: 0,
                    mod_revision: 0,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                };
                input.outer_kvs_len as usize
            ],
            live_count: 0,
        };
        scan.read_tx_attempt(tx, &state, input.deadline, input.max_batches)
            .await
    }
}
