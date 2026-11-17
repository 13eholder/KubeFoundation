use bytes::{Bytes, BytesMut};
use foundationdb::options::StreamingMode;
use foundationdb::{KeySelector, RangeOption, Transaction};
use futures::{StreamExt, TryStreamExt, stream};

use super::{Store, read_meta};
use crate::command::{KeyValue, RangeResult};
use crate::layout::{
    CHUNK_SIZE, KeyValueMeta, LatestRecord, Layout, Meta, REGISTRY_PREFIX, ValueHeader, decode_i64,
    valid_counter_prefix,
};
use crate::rev::{CommitVersion, RevisionCodec};
use crate::{Error, RangeQuery, continue_key};

pub fn fast_path_counter(query: &RangeQuery) -> Option<&str> {
    if query.revision != 0 || !query.count_only {
        return None;
    }
    let start = query.start.as_ref();
    let end = query.end.as_deref()?;
    let prefix = start.strip_suffix(b"/")?;
    if end.strip_suffix(&[b'/' + 1])? != prefix {
        return None;
    }
    let target = std::str::from_utf8(prefix.strip_prefix(REGISTRY_PREFIX)?).ok()?;
    valid_counter_prefix(target).then_some(target)
}

pub(super) async fn read_value(
    tx: &Transaction,
    layout: &Layout,
    key: &Bytes,
    cv: CommitVersion,
    raw_len: usize,
    chunks: usize,
) -> Result<Bytes, Error> {
    if chunks == 0 {
        return Ok(Bytes::new());
    }

    if chunks == 1 {
        let chunk = tx
            .get(&layout.pack_value_key(key, cv, 1), true)
            .await?
            .ok_or_else(|| Error::data_loss("missing value chunk", key))?;
        if chunk.len() != raw_len {
            return Err(Error::data_loss("invalid chunk length", key));
        }
        return Ok(Bytes::from_owner(chunk));
    }

    let mut buffer = BytesMut::with_capacity(raw_len);
    let mut remaining = chunks;
    let (mut cursor, stop) = layout.value_chunks_range(key, cv, 1);
    loop {
        let batch = tx
            .get_range(
                &RangeOption {
                    limit: Some(remaining),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((cursor.as_slice(), stop.as_slice()))
                },
                1,
                true,
            )
            .await?;

        if batch.is_empty() {
            break;
        }

        for row in batch.iter() {
            buffer.extend_from_slice(row.value());
        }

        remaining -= batch.len();
        if remaining == 0 || !batch.more() {
            break;
        }

        cursor = continue_key(batch.last().expect("nonempty value batch").key()).to_vec();
    }

    if buffer.len() != raw_len {
        return Err(Error::data_loss("missing value chunk", key));
    }

    Ok(buffer.freeze())
}

async fn historical_visible_at(
    tx: &Transaction,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    r: i64,
) -> Result<Option<KeyValueMeta>, Error> {
    let (begin, _) = layout.value_range(key);
    let (_, end) = layout.value_version_range(key, codec.versionstamp(r));

    let selected = tx.get_key(&KeySelector::last_less_than(end), true).await?;
    if selected.as_ref() < begin.as_slice() {
        return Ok(None);
    }

    let (_, cv, _) = layout.unpack_value_key(selected.as_ref())?;
    let raw = tx
        .get(&layout.pack_value_key(key, cv, 0), true)
        .await?
        .ok_or_else(|| Error::data_loss("missing chunk0", key))?;

    Ok(ValueHeader::decode(&raw)?.view(cv, codec.to_revision(cv)))
}

async fn visible_at(
    tx: &Transaction,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    l: &LatestRecord,
    r: i64,
) -> Result<Option<KeyValueMeta>, Error> {
    let l_rev = codec.to_revision(l.mod_commit);
    if l_rev <= r {
        Ok(l.view(l_rev))
    } else {
        historical_visible_at(tx, layout, codec, key, r).await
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
        let key = self.layout.pack_counter_key(target);

        let (rv, raw) = self
            .db
            .read(|tx| {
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
            revision: self.codec.rv_upper(rv),
        })
    }

    async fn range_scan(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        let (mut cursor, stop) = self.layout.latest_range(&query.start, query.end.as_deref());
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
                self.db
                    .read(|tx| async move {
                        match self
                            .read_page(&tx, query, (cursor, stop), revisions, remaining)
                            .await
                        {
                            Err(Error::Fdb(e)) => Err(e),
                            result => Ok(result),
                        }
                    })
                    .await??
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
        tx: &Transaction,
        query: &RangeQuery,
        bounds: (&[u8], &[u8]),
        revisions: Option<(i64, i64)>,
        remaining: i64,
    ) -> Result<ScanPage, Error> {
        let rv = tx.get_read_version().await?;
        let (read_revision, header_revision) = match revisions {
            Some(fixed) => fixed,
            None => {
                let current = self.codec.rv_upper(rv);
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
        let compact = read_meta(tx, &self.layout, Meta::CompactRevision, true).await?;
        if read_revision < compact {
            return Err(Error::Compacted);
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
                    let key = self.layout.unpack_latest_key(batch[index].key())?;
                    let l = LatestRecord::decode(batch[index].value())?;
                    let visible =
                        visible_at(tx, &self.layout, self.codec, &key, &l, read_revision).await?;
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
                let value = if query.keys_only {
                    Bytes::new()
                } else {
                    read_value(
                        tx,
                        &self.layout,
                        &key,
                        visible.commit,
                        visible.raw_len as usize,
                        (visible.raw_len as usize).div_ceil(CHUNK_SIZE),
                    )
                    .await?
                };
                Ok(Some(KeyValue {
                    key,
                    value,
                    mod_revision: visible.mod_rev,
                    create_revision: visible.create_rev,
                    version: visible.version,
                    lease: visible.lease,
                }))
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
