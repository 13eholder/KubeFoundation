use std::time::Duration;

use bytes::Bytes;
use tokio::time::timeout;

use crate::command::{KeyValue, RangeQuery, RangeResult};
use crate::error::Error;
use crate::fdb::{Read, Tx};
use crate::layout::{Layout, Meta, Visible, continue_key};
use crate::rev::RevisionCodec;
use crate::store::counter::fast_path_resource;
use crate::store::{SCAN_BATCH, Store, read_meta_required};
use crate::value::ChunkAssembly;

struct VisibleRead {
    visible: Visible,
    chunk0: Option<Bytes>,
}

pub(super) async fn read_value(
    tx: &Tx<'_>,
    layout: &Layout,
    key: &Bytes,
    visible: &Visible,
    chunk0: Option<Bytes>,
) -> Result<Bytes, Error> {
    if visible.plan.chunks == 1 {
        let raw = match chunk0 {
            Some(raw) => raw,
            None => tx
                .get(&layout.v_key(key, visible.commit, 0), Read::Snapshot)
                .await?
                .ok_or_else(|| Error::data_loss("missing chunk0", key))?,
        };
        let offset = raw.len() - Layout::chunk0_payload(&raw)?.len();
        return Ok(raw.slice(offset..));
    }
    let mut assembly = ChunkAssembly::new(visible.plan);
    let mut start = 0;
    if let Some(raw) = chunk0 {
        assembly.push(Layout::chunk0_payload(&raw)?);
        start = 1;
    }
    let (mut cursor, stop) = layout.v_chunks_range(key, visible.commit, start as i64);
    loop {
        let batch = tx
            .range(
                (cursor, stop.clone()),
                Some(visible.plan.chunks - start),
                false,
            )
            .await?;
        if batch.is_empty() {
            break;
        }
        for row in batch.iter() {
            layout.push_value_chunk(&mut assembly, row.key(), row.value())?;
        }
        if !batch.more() {
            break;
        }
        cursor = continue_key(
            batch
                .last()
                .map(|row| row.key())
                .ok_or_else(|| Error::data_loss("empty value batch", key))?,
        )
        .to_vec();
    }
    assembly.finish()
}

async fn historical_visible_at(
    tx: &Tx<'_>,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    r: i64,
) -> Result<Option<VisibleRead>, Error> {
    let (begin, _) = layout.v_range(key);
    let (_, end) = layout.v_version_range(key, codec.versionstamp(r));
    let batch = tx.range((begin, end), Some(1), true).await?;
    let Some(row) = batch.first() else {
        return Ok(None);
    };
    let (_, cv, _) = layout.unpack_v_key(row.key())?;
    let raw = tx
        .get(&layout.v_key(key, cv, 0), Read::Snapshot)
        .await?
        .ok_or_else(|| Error::data_loss("missing chunk0", key))?;
    let visible = Layout::header_view(&raw, cv, codec)?;
    Ok(visible.map(|visible| VisibleRead {
        visible,
        chunk0: Some(raw),
    }))
}

async fn visible_at(
    tx: &Tx<'_>,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    l: &crate::layout::LRecord,
    r: i64,
) -> Result<Option<VisibleRead>, Error> {
    let l_rev = codec.from_commit(l.mod_commit);
    if l_rev <= r {
        Ok(l.live_view(codec)?.map(|visible| VisibleRead {
            visible,
            chunk0: None,
        }))
    } else {
        historical_visible_at(tx, layout, codec, key, r).await
    }
}

struct ScanPage {
    read_revision: i64,
    header_revision: i64,
    values: Vec<KeyValue>,
    count: i64,
    next_cursor: Option<Vec<u8>>,
}

impl Store {
    pub async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        if let Some(resource) = fast_path_resource(&query) {
            return self.range_fast_count(resource).await;
        }
        self.range_scan(query).await
    }

    async fn range_fast_count(&self, resource: &str) -> Result<RangeResult, Error> {
        let bounds = self.layout.counter_range(resource);
        let bounds = &bounds;
        let (rv, batch) = self
            .runner
            .read(|tx| async move {
                let tx = Tx::new(&tx);
                let rv = tx.read_version().await?;
                let batch = tx.range(bounds.clone(), None, false).await?;
                Ok((rv, batch))
            })
            .await?;
        if batch.more() {
            return Err(Error::data_loss(
                "counter shard scan truncated",
                resource.as_bytes(),
            ));
        }
        let mut count = 0i64;
        for row in batch.iter() {
            count += Layout::decode_counter(row.value())?;
        }
        Ok(RangeResult {
            kvs: vec![],
            more: false,
            count,
            revision: self.codec.read_upper(rv),
        })
    }

    async fn range_scan(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        let is_point = query.end.as_deref().and_then(|end| end.strip_suffix(&[0]))
            == Some(query.start.as_ref());
        let _permit = if is_point {
            None
        } else {
            Some(
                timeout(Duration::from_secs(5), self.scan_permits.acquire())
                    .await
                    .map_err(|_| Error::Timeout)?
                    .map_err(|_| Error::Internal("scan semaphore closed".into()))?,
            )
        };
        let (mut cursor, stop) = self.layout.l_range(&query.start, query.end.as_deref());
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
                self.runner
                    .read(|tx| async move {
                        let tx = Tx::new(&tx);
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

    async fn read_page(
        &self,
        tx: &Tx<'_>,
        query: &RangeQuery,
        bounds: (&[u8], &[u8]),
        revisions: Option<(i64, i64)>,
        remaining: i64,
    ) -> Result<ScanPage, Error> {
        let rv = tx.read_version().await?;
        let (read_revision, header_revision) = match revisions {
            Some(fixed) => fixed,
            None => {
                let current = self.codec.read_upper(rv);
                let resolved = if query.revision > 0 {
                    if query.revision > current {
                        return Err(Error::FutureRevision);
                    }
                    query.revision
                } else {
                    current
                };
                let compact =
                    read_meta_required(tx, &self.layout, Meta::CompactRev, Read::Snapshot).await?;
                if query.revision > 0 && resolved < compact {
                    return Err(Error::Compacted);
                }
                (resolved, current)
            }
        };
        let batch = tx
            .range(
                (bounds.0.to_vec(), bounds.1.to_vec()),
                Some(SCAN_BATCH),
                false,
            )
            .await?;
        let mut values = Vec::new();
        let mut count = 0;
        let mut index = 0;
        while index < batch.len() {
            let (key, l) = self
                .layout
                .decode_l(batch[index].key(), batch[index].value())?;
            index += 1;
            if let Some(info) =
                visible_at(tx, &self.layout, self.codec, &key, &l, read_revision).await?
            {
                count += 1;
                if (values.len() as i64) < remaining {
                    let value = if query.keys_only {
                        Bytes::new()
                    } else {
                        read_value(tx, &self.layout, &key, &info.visible, info.chunk0).await?
                    };
                    values.push(KeyValue {
                        key,
                        value,
                        mod_revision: info.visible.mod_rev,
                        create_revision: info.visible.create_rev,
                        version: info.visible.version,
                        lease: 0,
                    });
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
