use bytes::Bytes;
use tokio::time::{Instant, timeout_at};

use crate::command::{KeyValue, RangeQuery, RangeResult};
use crate::error::Error;
use crate::fdb::{OP_BUDGET, Read, Step, Tx};
use crate::layout::{Layout, Meta, Visible, continue_key};
use crate::rev::RevisionCodec;
use crate::store::counter::fast_path_resource;
use crate::store::{SCAN_BATCH, Store, read_meta_required};
use crate::value::ChunkAssembly;

const KV_OVERHEAD: usize = 64;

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
        return Ok(Bytes::copy_from_slice(Layout::chunk0_payload(&raw)?));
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
        for (k, v) in batch.iter() {
            layout.push_value_chunk(&mut assembly, k, v)?;
        }
        if !batch.more() {
            break;
        }
        cursor = continue_key(
            batch
                .last_key()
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
    let (_, end) = layout.v_version_range(key, codec.versionstamp(r)?);
    let batch = tx.range((begin, end), Some(1), true).await?;
    let Some((k, _)) = batch.iter().next() else {
        return Ok(None);
    };
    let (_, cv, _) = layout.unpack_v_key(k)?;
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
    let l_rev = codec.from_commit(l.mod_commit)?;
    if l_rev <= r {
        Ok(l.live_view(codec)?.map(|visible| VisibleRead {
            visible,
            chunk0: None,
        }))
    } else {
        historical_visible_at(tx, layout, codec, key, r).await
    }
}

struct ScanState {
    r: Option<i64>,
    header_rev: Option<i64>,
    cursor: Vec<u8>,
    kvs: Vec<KeyValue>,
    count: i64,
    bytes_estimate: usize,
}

impl Store {
    pub async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        let deadline = Instant::now() + OP_BUDGET;
        if let Some(resource) = fast_path_resource(&query) {
            return self.range_fast_count(resource, deadline).await;
        }
        self.range_scan(query, deadline).await
    }

    async fn range_fast_count(
        &self,
        resource: &str,
        deadline: Instant,
    ) -> Result<RangeResult, Error> {
        self.runner
            .read(
                (self, resource, self.layout.counter_range(resource)),
                deadline,
                |tx, (store, resource, bounds)| {
                    Box::pin(async move {
                        let rv = tx.read_version().await?;
                        let batch = tx.range(bounds.clone(), None, false).await?;
                        if batch.more() {
                            return Err(Error::data_loss(
                                "counter shard scan truncated",
                                resource.as_bytes(),
                            ));
                        }
                        let mut sum = 0i64;
                        for (_, value) in batch.iter() {
                            sum += Layout::decode_counter(value)?;
                        }
                        Ok(Step::Done(RangeResult {
                            kvs: vec![],
                            more: false,
                            count: sum,
                            revision: store.codec.read_upper(rv)?,
                        }))
                    })
                },
            )
            .await
    }

    async fn range_scan(&self, query: RangeQuery, deadline: Instant) -> Result<RangeResult, Error> {
        let is_point = query.end.as_deref().and_then(|end| end.strip_suffix(&[0]))
            == Some(query.start.as_ref());
        let _permit = if is_point {
            None
        } else {
            Some(
                timeout_at(deadline, self.scan_permits.acquire())
                    .await
                    .map_err(|_| Error::Timeout)?
                    .map_err(|_| Error::Internal("scan semaphore closed".into()))?,
            )
        };
        let (cursor, stop) = self.layout.l_range(&query.start, query.end.as_deref());
        let mut state = ScanState {
            r: None,
            header_rev: None,
            cursor,
            kvs: vec![],
            count: 0,
            bytes_estimate: 0,
        };
        self.runner
            .read(
                (self, &query, stop, &mut state),
                deadline,
                |tx, (store, query, stop, st)| {
                    Box::pin(async move {
                        let layout = &store.layout;
                        let codec = store.codec;
                        let rv = tx.read_version().await?;
                        if st.header_rev.is_none() {
                            st.header_rev = Some(codec.read_upper(rv)?);
                        }
                        let read_r = match st.r {
                            Some(fixed) => fixed,
                            None => {
                                let current = st.header_rev.unwrap();
                                let resolved = if query.revision > 0 {
                                    if query.revision > current {
                                        return Err(Error::FutureRevision);
                                    }
                                    query.revision
                                } else {
                                    current
                                };
                                let compact = read_meta_required(
                                    tx,
                                    layout,
                                    Meta::CompactRev,
                                    Read::Snapshot,
                                )
                                .await?;
                                if query.revision > 0 && resolved < compact {
                                    return Err(Error::Compacted);
                                }
                                st.r = Some(resolved);
                                resolved
                            }
                        };
                        let batch = tx
                            .range((st.cursor.clone(), stop.clone()), Some(SCAN_BATCH), false)
                            .await?;
                        let mut batch_kvs: Vec<KeyValue> = vec![];
                        let mut batch_count = 0i64;
                        let mut batch_bytes = 0usize;
                        let mut index = 0;
                        while index < batch.len() {
                            let (k, v) = batch
                                .get(index)
                                .ok_or_else(|| Error::data_loss("bad batch index", b""))?;
                            index += 1;
                            let (key, l) = layout.decode_l(k, v)?;
                            if let Some(info) =
                                visible_at(tx, layout, codec, &key, &l, read_r).await?
                            {
                                batch_count += 1;
                                let collect = !query.count_only
                                    && (query.limit <= 0
                                        || ((st.kvs.len() + batch_kvs.len()) as i64) < query.limit);
                                if collect {
                                    let value = if query.keys_only {
                                        Bytes::new()
                                    } else {
                                        read_value(tx, layout, &key, &info.visible, info.chunk0)
                                            .await?
                                    };
                                    batch_bytes += key.len() + value.len() + KV_OVERHEAD;
                                    if st.bytes_estimate + batch_bytes > store.max_response_bytes {
                                        return Err(Error::ResponseTooLarge);
                                    }
                                    batch_kvs.push(KeyValue {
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
                        if batch.more() {
                            let last = batch.last_key().ok_or_else(|| {
                                Error::data_loss("empty scan batch with more", b"")
                            })?;
                            st.cursor = continue_key(last).to_vec();
                        }
                        st.count += batch_count;
                        st.bytes_estimate += batch_bytes;
                        st.kvs.append(&mut batch_kvs);
                        if batch.more() {
                            Ok(Step::Continue)
                        } else {
                            Ok(Step::Done(()))
                        }
                    })
                },
            )
            .await?;
        let header_rev = state
            .header_rev
            .ok_or_else(|| Error::Internal("range finished without revision".into()))?;
        Ok(RangeResult {
            kvs: state.kvs,
            more: !query.count_only && query.limit > 0 && state.count > query.limit,
            count: state.count,
            revision: header_rev,
        })
    }
}
