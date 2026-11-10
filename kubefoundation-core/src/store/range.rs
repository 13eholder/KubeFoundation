use bytes::Bytes;
use foundationdb::options::StreamingMode;
use foundationdb::{RangeOption, Transaction};
use kubefoundation_proto::mvccpb;
use tokio::sync::Mutex;

use crate::error::Error;
use crate::fdb::Step;
use crate::layout::{LRecord, Layout, M_COMPACT_REV, V_HEADER_LEN, VHeader, continue_key};
use crate::rev::RevisionCodec;
use crate::store::counter::{FastPathRange, fast_path_resource};
use crate::store::{SCAN_BATCH, Store, read_m};
use crate::value::{self, ChunkAssembly, ValueLayout};

#[derive(Debug, Clone)]
pub struct RangeQuery {
    pub start: Bytes,
    pub end: Option<Bytes>,
    pub revision: i64,
    pub limit: i64,
    pub keys_only: bool,
    pub count_only: bool,
}

#[derive(Debug, Clone)]
pub struct RangeResult {
    pub kvs: Vec<mvccpb::KeyValue>,
    pub more: bool,
    pub count: i64,
    pub revision: i64,
}

const KV_OVERHEAD: usize = 64;

struct VisibleAt {
    mod_rev: i64,
    create_rev: i64,
    version: i64,
    vs: [u8; 10],
    plan: ValueLayout,
}

pub(super) async fn read_value_at(
    tx: &Transaction,
    layout: &Layout,
    key: &Bytes,
    vs: [u8; 10],
    plan: ValueLayout,
) -> Result<Bytes, Error> {
    let vs_full = foundationdb::tuple::Versionstamp::complete(vs, 0);
    let (begin, stop) = layout.v_version_range(key, vs_full.clone());
    let mut cursor = begin;
    let mut assembly = ChunkAssembly::new(plan);
    let mut fetched = 0usize;
    while fetched < plan.chunks {
        let opt = RangeOption {
            limit: Some(plan.chunks - fetched),
            mode: StreamingMode::WantAll,
            ..RangeOption::from((cursor.clone(), stop.clone()))
        };
        let kvs = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
        if kvs.is_empty() {
            break;
        }
        for kv in kvs.iter() {
            let (_, parsed_vs, chunk) = layout.unpack_v_key(kv.key())?;
            if parsed_vs != vs_full {
                return Err(Error::data_loss("value chunk version mismatch", key));
            }
            let raw = kv.value();
            if chunk == 0 {
                if raw.len() < V_HEADER_LEN {
                    return Err(Error::data_loss("short chunk0", key));
                }
                assembly.push(0, Bytes::copy_from_slice(&raw[V_HEADER_LEN..]))?;
            } else {
                assembly.push(chunk.unsigned_abs() as usize, Bytes::copy_from_slice(raw))?;
            }
            fetched += 1;
            cursor = continue_key(kv.key()).to_vec();
        }
        if !kvs.more() {
            break;
        }
    }
    assembly.finish()
}

async fn historical_visible_at(
    tx: &Transaction,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    r: i64,
) -> Result<Option<VisibleAt>, Error> {
    let (begin, stop) = layout.v_range(key);
    let mut end = stop;
    loop {
        let opt = RangeOption {
            mode: StreamingMode::WantAll,
            ..RangeOption::from((begin.clone(), end.clone())).rev()
        };
        let kvs = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
        let mut last_key: Option<Vec<u8>> = None;
        for kv in kvs.iter() {
            last_key = Some(kv.key().to_vec());
            let (_, vs, chunk) = layout.unpack_v_key(kv.key())?;
            if chunk != 0 {
                continue;
            }
            let mut vs10 = [0u8; 10];
            vs10.copy_from_slice(vs.transaction_version());
            let rev = codec.from_commit(&vs10)?;
            if rev > r {
                continue;
            }
            let raw = kv.value();
            if raw.len() < V_HEADER_LEN {
                return Err(Error::data_loss("short chunk0", key));
            }
            let header = VHeader::decode(raw)?;
            if header.version == 0 {
                return Ok(None);
            }
            let create_rev = if header.create_self {
                rev
            } else {
                header.create_rev
            };
            let plan = value::plan(header.raw_len as usize)?;
            return Ok(Some(VisibleAt {
                mod_rev: rev,
                create_rev,
                version: header.version,
                vs: vs10,
                plan,
            }));
        }
        match (kvs.more(), last_key) {
            (true, Some(k)) => {
                end = k;
            }
            _ => return Ok(None),
        }
    }
}

async fn visible_at(
    tx: &Transaction,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    l: &LRecord,
    r: i64,
) -> Result<Option<VisibleAt>, Error> {
    let l_rev = codec.from_commit(&l.mod_commit)?;
    if l_rev <= r {
        if l.tombstone {
            return Ok(None);
        }
        let create_rev = if l.create_self { l_rev } else { l.create_rev };
        Ok(Some(VisibleAt {
            mod_rev: l_rev,
            create_rev,
            version: l.version,
            vs: l.mod_commit,
            plan: value::plan(l.raw_len as usize)?,
        }))
    } else {
        historical_visible_at(tx, layout, codec, key, r).await
    }
}

struct ScanState {
    r: Option<i64>,
    header_rev: Option<i64>,
    cursor: Vec<u8>,
    kvs: Vec<mvccpb::KeyValue>,
    count: i64,
    bytes_estimate: usize,
}

impl Store {
    pub async fn range(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        let fast = fast_path_resource(
            &FastPathRange {
                start: query.start.to_vec(),
                end: query.end.as_ref().map(|e| e.to_vec()),
            },
            query.revision,
            query.count_only,
            query.limit,
        );
        if let Some(resource) = fast {
            return self.range_fast_count(&resource).await;
        }
        self.range_scan(query).await
    }

    async fn range_fast_count(&self, resource: &str) -> Result<RangeResult, Error> {
        let layout = self.layout.clone();
        let codec = self.codec;
        let bounds = layout.counter_range(resource);
        let resource = resource.to_string();
        let (count, revision) = self
            .runner
            .read(|tx| {
                let (begin, stop) = bounds.clone();
                let resource = resource.clone();
                Box::pin(async move {
                    let rv = tx.get_read_version().await.map_err(Error::from)?;
                    let opt = RangeOption {
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((begin, stop))
                    };
                    let kvs = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
                    if kvs.more() {
                        return Err(Error::data_loss(
                            "counter shard scan truncated",
                            resource.as_bytes(),
                        ));
                    }
                    let mut sum = 0i64;
                    for kv in kvs.iter() {
                        let raw = kv.value();
                        if raw.len() != 8 {
                            return Err(Error::data_loss("bad counter value", resource.as_bytes()));
                        }
                        sum += i64::from_le_bytes(raw.try_into().unwrap());
                    }
                    Ok(Step::Done((sum, rv)))
                })
            })
            .await?;
        let revision = codec.read_upper(revision)?;
        Ok(RangeResult {
            kvs: vec![],
            more: false,
            count,
            revision,
        })
    }

    async fn range_scan(&self, query: RangeQuery) -> Result<RangeResult, Error> {
        let is_point = query.end.as_deref() == Some(&continue_key(&query.start)[..]);
        let permit = if is_point {
            None
        } else {
            Some(
                self.scan_permits
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::Internal("scan semaphore closed".into()))?,
            )
        };
        let layout = self.layout.clone();
        let codec = self.codec;
        let max_bytes = self.max_response_bytes;
        let (init_cursor, stop) = layout.l_range(&query.start, query.end.as_deref());
        let state = std::sync::Arc::new(Mutex::new(ScanState {
            r: None,
            header_rev: None,
            cursor: init_cursor,
            kvs: vec![],
            count: 0,
            bytes_estimate: 0,
        }));
        self.runner
            .read(|tx| {
                let layout = layout.clone();
                let query = query.clone();
                let stop = stop.clone();
                let state = state.clone();
                Box::pin(async move {
                    let mut st = state.lock().await;
                    let rv = tx.get_read_version().await.map_err(Error::from)?;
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
                            let compact = read_m(tx, &layout, M_COMPACT_REV)
                                .await?
                                .ok_or_else(|| Error::data_loss("missing compact_rev", b""))?;
                            if query.revision > 0 && resolved < compact {
                                return Err(Error::Compacted);
                            }
                            st.r = Some(resolved);
                            resolved
                        }
                    };
                    let opt = RangeOption {
                        limit: Some(SCAN_BATCH),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((st.cursor.clone(), stop))
                    };
                    let batch = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
                    let rows: Vec<(Vec<u8>, Vec<u8>)> = batch
                        .iter()
                        .map(|kv| (kv.key().to_vec(), kv.value().to_vec()))
                        .collect();
                    let more = batch.more();
                    let mut batch_kvs: Vec<mvccpb::KeyValue> = vec![];
                    let mut batch_count = 0i64;
                    let mut batch_bytes = 0usize;
                    let mut last: Option<Vec<u8>> = None;
                    for (l_key, l_value) in rows {
                        let l = LRecord::decode(&l_value)?;
                        let key = layout.unpack_l_key(&l_key)?;
                        if let Some(info) = visible_at(tx, &layout, codec, &key, &l, read_r).await?
                        {
                            batch_count += 1;
                            let collect = !query.count_only
                                && (query.limit <= 0
                                    || ((st.kvs.len() + batch_kvs.len()) as i64) < query.limit);
                            if collect {
                                let value = if query.keys_only {
                                    Bytes::new()
                                } else {
                                    read_value_at(tx, &layout, &key, info.vs, info.plan).await?
                                };
                                batch_bytes += key.len() + value.len() + KV_OVERHEAD;
                                if st.bytes_estimate + batch_bytes > max_bytes {
                                    return Err(Error::ResponseTooLarge);
                                }
                                batch_kvs.push(mvccpb::KeyValue {
                                    key,
                                    value,
                                    mod_revision: info.mod_rev,
                                    create_revision: info.create_rev,
                                    version: info.version,
                                    lease: 0,
                                });
                            }
                        }
                        last = Some(l_key);
                    }
                    st.count += batch_count;
                    st.bytes_estimate += batch_bytes;
                    st.kvs.append(&mut batch_kvs);
                    if more {
                        if let Some(k) = last {
                            st.cursor = continue_key(&k).to_vec();
                        }
                        Ok(Step::Continue)
                    } else {
                        Ok(Step::Done(()))
                    }
                })
            })
            .await?;
        drop(permit);
        let st = std::sync::Arc::try_unwrap(state)
            .map_err(|_| Error::Internal("scan state still shared".into()))?
            .into_inner();
        let header_rev = st
            .header_rev
            .ok_or_else(|| Error::Internal("range finished without revision".into()))?;
        let more = !query.count_only && query.limit > 0 && st.count > query.limit;
        Ok(RangeResult {
            kvs: st.kvs,
            more,
            count: st.count,
            revision: header_rev,
        })
    }
}
