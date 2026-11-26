use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tokio::time::{Instant as TokioInstant, timeout_at};

use super::Mvcc;
use super::counter::{CounterTarget, counter_target, read_counter};
use super::value::read_kv;
use crate::Error;
use crate::command::{KeyValue, RangeQuery, RangeResult};
use crate::fdb::{KeySelector, RangeOption, ReadOutcome, StreamingMode, Tx, TxBudget, run_at};
use crate::layout::{KeyValueMeta, LatestRecord, Layout, ValueHeader};
use crate::metrics::TxOp;
use crate::rev::RevisionCodec;
use crate::util::continue_key;

const MAX_RANGE_TX_DURATION: Duration = Duration::from_millis(2000);
const MAX_RANGE_TX_BATCHES: usize = 16;

const PAGE_COUNT_CACHE_CAPACITY: usize = 1024;
const PAGE_COUNT_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Clone, PartialEq, Eq, Hash)]
struct PageCountKey {
    start: Bytes,
    end: Option<Bytes>,
    revision: i64,
}

struct PageCountEntry {
    remaining: i64,
    inserted_at: Instant,
    last_used: u64,
}

pub(super) struct PageCountCache {
    entries: HashMap<PageCountKey, PageCountEntry>,
    clock: u64,
}

impl PageCountCache {
    pub(super) fn new() -> Self {
        Self {
            entries: HashMap::new(),
            clock: 0,
        }
    }

    fn get(&mut self, key: &PageCountKey) -> Option<i64> {
        let now = Instant::now();
        let expired = self.entries.get(key).is_some_and(|entry| {
            now.saturating_duration_since(entry.inserted_at) >= PAGE_COUNT_CACHE_TTL
        });
        if expired {
            self.entries.remove(key);
            return None;
        }
        let entry = self.entries.get_mut(key)?;
        self.clock += 1;
        entry.last_used = self.clock;
        Some(entry.remaining)
    }

    fn insert(&mut self, key: PageCountKey, remaining: i64) {
        if remaining <= 0 {
            return;
        }
        let now = Instant::now();
        if !self.entries.contains_key(&key) && self.entries.len() >= PAGE_COUNT_CACHE_CAPACITY {
            self.entries.retain(|_, entry| {
                now.saturating_duration_since(entry.inserted_at) < PAGE_COUNT_CACHE_TTL
            });
            if self.entries.len() >= PAGE_COUNT_CACHE_CAPACITY
                && let Some(evict) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(k, _)| k.clone())
            {
                self.entries.remove(&evict);
            }
        }
        self.clock += 1;
        self.entries.insert(
            key,
            PageCountEntry {
                remaining,
                inserted_at: now,
                last_used: self.clock,
            },
        );
    }
}

async fn historical_visible_at(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    revision: i64,
) -> Result<Option<KeyValueMeta>, Error> {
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

    Ok(ValueHeader::decode(&raw)?.view(commit, codec.to_revision(commit)))
}

async fn visible_at(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    latest: &LatestRecord,
    revision: i64,
) -> Result<Option<KeyValueMeta>, Error> {
    let latest_rev = codec.to_revision(latest.mod_commit);
    if latest_rev <= revision {
        Ok(latest.view(latest_rev))
    } else {
        historical_visible_at(tx, layout, codec, key, revision).await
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

pub(super) struct TxAttemptOutcome {
    pub(super) revisions: (i64, i64),
    known_total: Option<i64>,
    pub(super) values: Vec<KeyValue>,
    live_count: i64,
    pub(super) status: TxAttemptStatus,
}

pub(super) struct AttemptInput<'a> {
    pub(super) query: &'a RangeQuery,
    pub(super) bounds: (&'a [u8], &'a [u8]),
    pub(super) revisions_on_entry: Option<(i64, i64)>,
    pub(super) known_total_on_entry: Option<i64>,
    pub(super) counter_target: Option<CounterTarget<'a>>,
    pub(super) outer_kvs_len: i64,
    pub(super) deadline: TokioInstant,
    pub(super) max_batches: usize,
}

struct BatchInput<'a> {
    bounds: (&'a [u8], &'a [u8]),
    read_revision: i64,
    check_compact: bool,
    remaining: i64,
    stop_at_limit: bool,
}

struct RangeScan<'a> {
    mvcc: &'a Mvcc,
    query: &'a RangeQuery,
    budget: TxBudget,
    counter_target: Option<CounterTarget<'a>>,
    initial_cursor: Vec<u8>,
    stop: Vec<u8>,
}

impl<'a> RangeScan<'a> {
    fn new(mvcc: &'a Mvcc, query: &'a RangeQuery) -> Self {
        let budget = if query.span.is_point() {
            TxBudget::SinglePoint
        } else {
            TxBudget::Unbounded
        };
        let counter_target = (!query.count_only).then(|| counter_target(query)).flatten();
        let end = query.span.end();
        let (initial_cursor, stop) = mvcc
            .cluster
            .layout
            .latest_range(query.span.start(), end.as_deref());
        Self {
            mvcc,
            query,
            budget,
            counter_target,
            initial_cursor,
            stop,
        }
    }

    async fn run(&self) -> Result<RangeResult, Error> {
        let cached_count =
            if self.query.revision > 0 && !self.query.count_only && self.query.limit > 0 {
                let key = PageCountKey {
                    start: Bytes::copy_from_slice(self.query.span.start()),
                    end: self.query.span.end(),
                    revision: self.query.revision,
                };
                self.mvcc
                    .page_counts
                    .lock()
                    .expect("page count cache poisoned")
                    .get(&key)
            } else {
                None
            };
        let mut cursor = self.initial_cursor.clone();
        let mut revisions = None;
        let mut known_total = cached_count;
        let mut kvs = Vec::new();
        let mut live_count = 0i64;

        loop {
            let attempt = {
                let cursor_ref = cursor.as_slice();
                let stop_ref = self.stop.as_slice();
                let outer_kvs_len = kvs.len() as i64;
                let mut reader = self.mvcc.cluster.db.read_tx(TxOp::Range, self.budget)?;
                loop {
                    let res = run_at(
                        reader.deadline(),
                        self.mvcc.read_tx_attempt(
                            reader.tx(),
                            AttemptInput {
                                query: self.query,
                                bounds: (cursor_ref, stop_ref),
                                revisions_on_entry: revisions,
                                known_total_on_entry: known_total,
                                counter_target: self.counter_target,
                                outer_kvs_len,
                                deadline: TokioInstant::now() + MAX_RANGE_TX_DURATION,
                                max_batches: MAX_RANGE_TX_BATCHES,
                            },
                        ),
                    )
                    .await;
                    if let ReadOutcome::Done(attempt) = reader.step(res).await? {
                        break attempt;
                    }
                }
            };

            revisions = Some(attempt.revisions);
            known_total = attempt.known_total;
            live_count += attempt.live_count;
            kvs.extend(attempt.values);

            match attempt.status {
                TxAttemptStatus::Continue(next) => cursor = next,
                TxAttemptStatus::Done => break,
                TxAttemptStatus::Exhausted => {
                    if let Some(total) = known_total
                        && live_count != total
                    {
                        return Err(Error::data_loss(
                            "range counter mismatch",
                            self.query.span.start(),
                        ));
                    }
                    break;
                }
            }
        }

        let (read_revision, header_revision) =
            revisions.expect("range_scan completes at least one attempt");
        let count = known_total.unwrap_or(live_count);
        let more = !self.query.count_only && self.query.limit > 0 && count > kvs.len() as i64;
        if more && let Some(last) = kvs.last() {
            self.mvcc.record_page_count(
                continue_key(&last.key),
                self.query.span.end(),
                read_revision,
                count - kvs.len() as i64,
            );
        }
        Ok(RangeResult {
            kvs,
            more,
            count,
            revision: header_revision,
        })
    }
}

impl Mvcc {
    pub(crate) async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        if query.count_only
            && let Some(target) = counter_target(&query)
        {
            return self.range_fast_count(target).await;
        }
        RangeScan::new(self, &query).run().await
    }

    async fn range_fast_count(&self, target: CounterTarget<'_>) -> Result<RangeResult, Error> {
        let mut reader = self
            .cluster
            .db
            .read_tx(TxOp::RangeCounter, TxBudget::SinglePoint)?;
        let (rv, count) = loop {
            let res = run_at(reader.deadline(), async {
                let tx = reader.tx();
                futures::try_join!(
                    async { tx.get_read_version().await.map_err(Error::from) },
                    read_counter(tx, &self.cluster.layout, target),
                )
            })
            .await;
            if let ReadOutcome::Done(result) = reader.step(res).await? {
                break result;
            }
        };

        Ok(RangeResult {
            kvs: vec![],
            more: false,
            count,
            revision: self.cluster.codec.max_revision(rv),
        })
    }

    async fn resolve_revisions(&self, tx: &Tx, revision: i64) -> Result<(i64, i64), Error> {
        let rv = tx.get_read_version().await?;
        let current = self.cluster.codec.max_revision(rv);
        let resolved = if revision > 0 {
            if revision > current {
                return Err(Error::FutureRevision);
            }
            revision
        } else {
            current
        };
        Ok((resolved, current))
    }

    async fn check_compact_revision(&self, tx: &Tx, read_revision: i64) -> Result<(), Error> {
        let compact = self.refresh_compact_revision(tx, true).await?;
        if read_revision < compact {
            return Err(Error::Compacted);
        }
        Ok(())
    }

    async fn read_tx_attempt(
        &self,
        tx: &Tx,
        input: AttemptInput<'_>,
    ) -> Result<TxAttemptOutcome, Error> {
        let AttemptInput {
            query,
            bounds,
            revisions_on_entry,
            known_total_on_entry,
            counter_target,
            outer_kvs_len,
            deadline,
            max_batches,
        } = input;
        let (revisions, known_total) = timeout_at(deadline, async {
            match revisions_on_entry {
                Some(fixed) => Ok::<_, Error>((fixed, known_total_on_entry)),
                None => match counter_target {
                    Some(target) => {
                        let (rv, count) = futures::try_join!(
                            async { tx.get_read_version().await.map_err(Error::from) },
                            read_counter(tx, &self.cluster.layout, target),
                        )?;
                        let current = self.cluster.codec.max_revision(rv);
                        Ok(((current, current), Some(count)))
                    }
                    None => {
                        let resolved = self.resolve_revisions(tx, query.revision).await?;
                        Ok((resolved, known_total_on_entry))
                    }
                },
            }
        })
        .await
        .map_err(|_| Error::Timeout)??;

        let (read_revision, _) = revisions;
        let need_compact = query.revision > 0 || revisions_on_entry.is_some();
        if need_compact && read_revision < self.cached_compact_revision() {
            return Err(Error::Compacted);
        }

        let target_live = if query.count_only {
            None
        } else {
            known_total.map(|total| {
                if query.limit > 0 {
                    query.limit.min(total)
                } else {
                    total
                }
            })
        };

        if target_live == Some(0) {
            return Ok(TxAttemptOutcome {
                revisions,
                known_total,
                values: Vec::new(),
                live_count: 0,
                status: TxAttemptStatus::Done,
            });
        }

        if bounds.0 >= bounds.1 {
            if need_compact {
                timeout_at(deadline, self.check_compact_revision(tx, read_revision))
                    .await
                    .map_err(|_| Error::Timeout)??;
            }
            return Ok(TxAttemptOutcome {
                revisions,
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
                return Ok(TxAttemptOutcome {
                    revisions,
                    known_total,
                    values: local_kvs,
                    live_count: local_live,
                    status: TxAttemptStatus::Continue(local_cursor),
                });
            }

            let collected_kvs = outer_kvs_len + local_kvs.len() as i64;
            let batch_remaining = if query.count_only {
                0
            } else if let Some(target) = target_live {
                target.saturating_sub(collected_kvs)
            } else if query.limit > 0 {
                (query.limit - collected_kvs).max(0)
            } else {
                i64::MAX
            };

            let page = match timeout_at(
                deadline,
                self.read_batch(
                    tx,
                    BatchInput {
                        bounds: (&local_cursor, bounds.1),
                        read_revision,
                        check_compact: need_compact && batches == 0,
                        remaining: batch_remaining,
                        stop_at_limit: target_live.is_some(),
                    },
                    !query.keys_only,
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
                    return Ok(TxAttemptOutcome {
                        revisions,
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
                return Ok(TxAttemptOutcome {
                    revisions,
                    known_total,
                    values: local_kvs,
                    live_count: local_live,
                    status: TxAttemptStatus::Done,
                });
            }

            match page.next_cursor {
                Some(next) => local_cursor = next,
                None => {
                    return Ok(TxAttemptOutcome {
                        revisions,
                        known_total,
                        values: local_kvs,
                        live_count: local_live,
                        status: TxAttemptStatus::Exhausted,
                    });
                }
            }
        }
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
        if bounds.0 >= bounds.1 {
            if check_compact {
                self.check_compact_revision(tx, read_revision).await?;
            }
            return Ok(BatchPage {
                values: Vec::new(),
                live_count: 0,
                next_cursor: None,
                truncated: false,
            });
        }
        if stop_at_limit && remaining <= 0 {
            if check_compact {
                self.check_compact_revision(tx, read_revision).await?;
            }
            return Ok(BatchPage {
                values: Vec::new(),
                live_count: 0,
                next_cursor: None,
                truncated: true,
            });
        }

        let (batch, compact) = futures::try_join!(
            async {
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
        let visible = stream::iter(0..batch.len())
            .map(|index| {
                let batch = &batch;
                async move {
                    let key = self.cluster.layout.unpack_latest_key(batch[index].key())?;
                    let latest = LatestRecord::decode(batch[index].value())?;
                    let visible = visible_at(
                        tx,
                        &self.cluster.layout,
                        self.cluster.codec,
                        &key,
                        &latest,
                        read_revision,
                    )
                    .await?;
                    Ok::<_, Error>(visible.map(|visible| (key, visible)))
                }
            })
            .buffered(self.config.scan_concurrency)
            .try_filter_map(|visible| std::future::ready(Ok(visible)));
        let rows = visible
            .enumerate()
            .map(|(index, result)| async move {
                let (key, visible) = result?;
                if index as i64 >= remaining {
                    return Ok::<_, Error>(None);
                }
                let kv = read_kv(tx, &self.cluster.layout, &key, &visible, fetch_value).await?;
                Ok(Some(kv))
            })
            .buffered(self.config.scan_concurrency);
        let mut rows = std::pin::pin!(rows);
        let mut values = Vec::new();
        let mut live_count = 0;
        let mut truncated = false;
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

        let next_cursor = if truncated {
            None
        } else if batch.more() {
            let last = batch
                .last()
                .ok_or_else(|| Error::data_loss("empty scan batch with more", b""))?;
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
impl Mvcc {
    pub(super) async fn read_tx_for_test(
        &self,
        tx: &Tx,
        input: AttemptInput<'_>,
    ) -> Result<TxAttemptOutcome, Error> {
        self.read_tx_attempt(tx, input).await
    }
}
