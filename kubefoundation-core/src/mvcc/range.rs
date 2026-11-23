use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::counter::fast_path_counter;
use super::value::read_kv;
use super::{Mvcc, read_meta};
use crate::Error;
use crate::command::{KeyValue, RangeQuery, RangeResult};
use crate::fdb::{KeySelector, RangeOption, StreamingMode, Tx};
use crate::layout::{KeyValueMeta, LatestRecord, Layout, Meta, ValueHeader, decode_i64};
use crate::metrics::TxOp;
use crate::rev::RevisionCodec;
use crate::util::continue_key;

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

pub(super) struct ScanPage {
    pub(super) read_revision: i64,
    pub(super) header_revision: i64,
    pub(super) values: Vec<KeyValue>,
    count: i64,
    next_cursor: Option<Vec<u8>>,
}

impl Mvcc {
    pub(crate) async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        if let Some(target) = fast_path_counter(&query) {
            return self.range_fast_count(target).await;
        }
        self.range_scan(query).await
    }

    async fn range_fast_count(&self, target: &str) -> Result<RangeResult, Error> {
        let key = self.cluster.layout.pack_counter_key(target);

        let (rv, raw) = self
            .cluster
            .db
            .read(TxOp::RangeCounter, |tx| {
                let key = key.clone();
                async move {
                    let rv = tx.get_read_version().await?;
                    let raw = tx.get(&key, true).await?;
                    Ok((rv, raw))
                }
            })
            .await?;

        let count = raw.as_deref().map(decode_i64).transpose()?.unwrap_or(0);
        Ok(RangeResult {
            kvs: vec![],
            more: false,
            count,
            revision: self.cluster.codec.max_revision(rv),
        })
    }

    async fn range_scan(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        let cached_count = if query.revision > 0 && !query.count_only && query.limit > 0 {
            let key = PageCountKey {
                start: query.start.clone(),
                end: query.end.clone(),
                revision: query.revision,
            };
            self.page_counts
                .lock()
                .expect("page count cache poisoned")
                .get(&key)
        } else {
            None
        };
        let stop_at_limit = cached_count.is_some();
        let (mut cursor, stop) = self
            .cluster
            .layout
            .latest_range(&query.start, query.end.as_deref());
        let mut revisions = None;
        let mut kvs = Vec::new();
        let mut count = 0;

        loop {
            let remaining = if query.count_only {
                0
            } else if query.limit > 0 {
                query.limit - kvs.len() as i64
            } else {
                i64::MAX
            };
            let page = {
                let cursor = cursor.as_slice();
                let stop = stop.as_slice();
                let query = &query;
                self.cluster
                    .db
                    .read(TxOp::Range, |tx| async move {
                        self.read_page(
                            &tx,
                            query,
                            (cursor, stop),
                            revisions,
                            remaining,
                            stop_at_limit,
                        )
                        .await
                    })
                    .await?
            };
            revisions = Some((page.read_revision, page.header_revision));
            count += page.count;
            kvs.extend(page.values);
            if let Some(cached) = cached_count
                && kvs.len() as i64 >= query.limit
            {
                let more = cached > query.limit;
                if more && let Some(last) = kvs.last() {
                    self.record_page_count(
                        continue_key(&last.key),
                        query.end.clone(),
                        page.read_revision,
                        cached - kvs.len() as i64,
                    );
                }
                return Ok(RangeResult {
                    kvs,
                    more,
                    count: cached,
                    revision: page.header_revision,
                });
            }
            match page.next_cursor {
                Some(next) => cursor = next,
                None => {
                    let more = !query.count_only && query.limit > 0 && count > query.limit;
                    if more && let Some(last) = kvs.last() {
                        self.record_page_count(
                            continue_key(&last.key),
                            query.end.clone(),
                            page.read_revision,
                            count - kvs.len() as i64,
                        );
                    }
                    return Ok(RangeResult {
                        kvs,
                        more,
                        count,
                        revision: page.header_revision,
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

    pub(super) async fn read_page(
        &self,
        tx: &Tx,
        query: &RangeQuery,
        bounds: (&[u8], &[u8]),
        revisions: Option<(i64, i64)>,
        remaining: i64,
        stop_at_limit: bool,
    ) -> Result<ScanPage, Error> {
        let rv = tx.get_read_version().await?;
        let (read_revision, header_revision) = match revisions {
            Some(fixed) => fixed,
            None => {
                let current = self.cluster.codec.max_revision(rv);
                let resolved = if query.revision > 0 {
                    if query.revision > current {
                        return Err(Error::FutureRevision);
                    }
                    query.revision
                } else {
                    current
                };
                (resolved, current)
            }
        };
        let need_compact = query.revision > 0 || revisions.is_some();
        if need_compact && read_revision < self.cached_compact_revision() {
            return Err(Error::Compacted);
        }
        if bounds.0 >= bounds.1 {
            if need_compact {
                let compact =
                    read_meta(tx, &self.cluster.layout, Meta::CompactRevision, true).await?;
                self.advance_compact_revision(compact);
                if read_revision < compact {
                    return Err(Error::Compacted);
                }
            }
            return Ok(ScanPage {
                read_revision,
                header_revision,
                values: Vec::new(),
                count: 0,
                next_cursor: None,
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
                if need_compact {
                    read_meta(tx, &self.cluster.layout, Meta::CompactRevision, true)
                        .await
                        .map(Some)
                } else {
                    Ok(None)
                }
            },
        )?;
        if let Some(compact) = compact {
            self.advance_compact_revision(compact);
            if read_revision < compact {
                return Err(Error::Compacted);
            }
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
                let kv =
                    read_kv(tx, &self.cluster.layout, &key, &visible, !query.keys_only).await?;
                Ok(Some(kv))
            })
            .buffered(self.config.scan_concurrency);
        let mut rows = std::pin::pin!(rows);
        let mut values = Vec::new();
        let mut count = 0;
        while let Some(value) = rows.try_next().await? {
            count += 1;
            if let Some(value) = value {
                values.push(value);
                if stop_at_limit && values.len() as i64 >= remaining {
                    break;
                }
            }
        }

        let next_cursor = if batch.more() {
            let last = batch
                .last()
                .ok_or_else(|| Error::data_loss("empty scan batch with more", b""))?;
            Some(continue_key(last.key()).to_vec())
        } else {
            None
        };

        Ok(ScanPage {
            read_revision,
            header_revision,
            values,
            count,
            next_cursor,
        })
    }
}
