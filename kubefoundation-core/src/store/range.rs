use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::counter::fast_path_counter;
use super::value::read_kv;
use super::{Store, read_meta};
use crate::Error;
use crate::command::{KeyValue, RangeQuery, RangeResult};
use crate::fdb::{KeySelector, RangeOption, StreamingMode, Tx};
use crate::layout::{KeyValueMeta, LatestRecord, Layout, Meta, ValueHeader, decode_i64};
use crate::metrics::TxOp;
use crate::rev::RevisionCodec;
use crate::util::continue_key;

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
    values: Vec<KeyValue>,
    count: i64,
    next_cursor: Option<Vec<u8>>,
}

impl Store {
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
                        self.read_page(&tx, query, (cursor, stop), revisions, remaining)
                            .await
                    })
                    .await?
            };
            revisions = Some((page.read_revision, page.header_revision));
            count += page.count;
            kvs.extend(page.values);
            match page.next_cursor {
                Some(next) => cursor = next,
                None => {
                    return Ok(RangeResult {
                        kvs,
                        more: !query.count_only && query.limit > 0 && count > query.limit,
                        count,
                        revision: page.header_revision,
                    });
                }
            }
        }
    }

    pub(super) async fn read_page(
        &self,
        tx: &Tx,
        query: &RangeQuery,
        bounds: (&[u8], &[u8]),
        revisions: Option<(i64, i64)>,
        remaining: i64,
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
        let compact = read_meta(tx, &self.cluster.layout, Meta::CompactRevision, true).await?;
        if read_revision < compact {
            return Err(Error::Compacted);
        }
        if bounds.0 >= bounds.1 {
            return Ok(ScanPage {
                read_revision,
                header_revision,
                values: Vec::new(),
                count: 0,
                next_cursor: None,
            });
        }

        let batch = tx
            .get_range(
                &RangeOption {
                    limit: Some(self.config.scan_batch),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from(bounds)
                },
                1,
                true,
            )
            .await?;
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
