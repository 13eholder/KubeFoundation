use bytes::Bytes;
use foundationdb::options::StreamingMode;
use foundationdb::{RangeOption, Transaction};
use tokio::time::{Instant, timeout_at};

use crate::command::{KeyValue, RangeQuery, RangeResult};
use crate::error::Error;
use crate::fdb::{OP_BUDGET, Step};
use crate::layout::{LRecord, Layout, M_COMPACT_REV, V_HEADER_LEN, VHeader, continue_key};
use crate::rev::RevisionCodec;
use crate::store::counter::fast_path_resource;
use crate::store::{SCAN_BATCH, Store, read_m};
use crate::value::{self, ChunkAssembly, ValueLayout};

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
    let (mut cursor, stop) = layout.v_version_range(key, vs_full.clone());
    let mut assembly = ChunkAssembly::new(plan);
    loop {
        let opt = RangeOption {
            limit: Some(plan.chunks),
            mode: StreamingMode::WantAll,
            ..RangeOption::from((cursor.as_slice(), stop.as_slice()))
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
            let chunk = usize::try_from(chunk)
                .map_err(|_| Error::data_loss("negative chunk index", key))?;
            let raw = kv.value();
            let payload = if chunk == 0 {
                raw.get(V_HEADER_LEN..)
                    .ok_or_else(|| Error::data_loss("short chunk0", key))?
            } else {
                raw
            };
            assembly.push(chunk, payload)?;
        }
        if !kvs.more() {
            break;
        }
        cursor = continue_key(kvs.iter().last().unwrap().key()).to_vec();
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
    let (begin, _) = layout.v_range(key);
    let (_, end) = layout.v_version_range(key, codec.versionstamp(r)?);
    let opt = RangeOption {
        limit: Some(1),
        mode: StreamingMode::WantAll,
        ..RangeOption::from((begin, end)).rev()
    };
    let kvs = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
    let Some(kv) = kvs.iter().next() else {
        return Ok(None);
    };
    let (_, vs, _) = layout.unpack_v_key(kv.key())?;
    let raw = tx
        .get(&layout.v_key(key, vs.clone(), 0), true)
        .await?
        .ok_or_else(|| Error::data_loss("missing chunk0", key))?;
    let header = VHeader::decode(&raw)?;
    if header.version == 0 {
        return Ok(None);
    }
    let mut vs10 = [0u8; 10];
    vs10.copy_from_slice(vs.transaction_version());
    let rev = codec.from_commit(&vs10)?;
    let create_rev = if header.create_self {
        rev
    } else {
        header.create_rev
    };
    Ok(Some(VisibleAt {
        mod_rev: rev,
        create_rev,
        version: header.version,
        vs: vs10,
        plan: value::plan(header.raw_len as usize)?,
    }))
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
                        let rv = tx.get_read_version().await.map_err(Error::from)?;
                        let opt = RangeOption {
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((bounds.0.as_slice(), bounds.1.as_slice()))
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
                                return Err(Error::data_loss(
                                    "bad counter value",
                                    resource.as_bytes(),
                                ));
                            }
                            sum += i64::from_le_bytes(raw.try_into().unwrap());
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
                                let compact = read_m(tx, layout, M_COMPACT_REV)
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
                            ..RangeOption::from((st.cursor.as_slice(), stop.as_slice()))
                        };
                        let batch = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
                        let mut batch_kvs: Vec<KeyValue> = vec![];
                        let mut batch_count = 0i64;
                        let mut batch_bytes = 0usize;
                        let mut index = 0;
                        while index < batch.len() {
                            let l = LRecord::decode(batch[index].value())?;
                            let key = layout.unpack_l_key(batch[index].key())?;
                            index += 1;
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
                                        read_value_at(tx, layout, &key, info.vs, info.plan).await?
                                    };
                                    batch_bytes += key.len() + value.len() + KV_OVERHEAD;
                                    if st.bytes_estimate + batch_bytes > store.max_response_bytes {
                                        return Err(Error::ResponseTooLarge);
                                    }
                                    batch_kvs.push(KeyValue {
                                        key,
                                        value,
                                        mod_revision: info.mod_rev,
                                        create_revision: info.create_rev,
                                        version: info.version,
                                        lease: 0,
                                    });
                                }
                            }
                        }
                        if batch.more() {
                            let last = batch.iter().last().ok_or_else(|| {
                                Error::data_loss("empty scan batch with more", b"")
                            })?;
                            st.cursor = continue_key(last.key()).to_vec();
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
