use std::future::Future;

use bytes::{Bytes, BytesMut};
use futures::future::BoxFuture;

use super::cache::{CommitHint, VALUE_CACHE_MAX_BYTES};
use super::{AuxFuture, race_aux};
use crate::Error;
use crate::command::KeyValue;
use crate::fdb::{RangeOption, StreamingMode, Tx};
use crate::layout::{CHUNK_SIZE, KeyValueMeta, Layout, VALUE_HEADER_LEN, ValueHeader};
use crate::metrics::{
    record_commit_hint_prefetch, record_range_get_range, record_range_historical_read,
};
use crate::rev::{CommitVersion, RevisionCodec};
use crate::util::continue_key;

enum ChunkScan {
    NeedHeader,
    Header { chunks: usize, raw_len: usize },
    Speculative { chunks: usize },
}

pub(super) struct SpeculativeValue {
    pub(super) raw_len: u32,
    pub(super) value: Bytes,
}

pub(super) struct Speculation<'a> {
    hint: CommitHint,
    aux: AuxFuture<'a, Result<SpeculativeValue, Error>>,
    settled: bool,
}

impl<'a> Speculation<'a> {
    pub(super) fn new(
        hint: CommitHint,
        fut: BoxFuture<'a, Result<SpeculativeValue, Error>>,
    ) -> Self {
        Self {
            hint,
            aux: AuxFuture::new(fut),
            settled: false,
        }
    }

    pub(super) fn start(tx: &'a Tx, layout: &'a Layout, key: &'a Bytes, hint: CommitHint) -> Self {
        Self::new(
            hint,
            Box::pin(read_value_speculative(
                tx,
                layout,
                key,
                hint.commit,
                hint.chunks,
            )),
        )
    }

    pub(super) fn matches(&self, meta: &KeyValueMeta) -> bool {
        self.hint.commit == meta.commit
            && self.hint.raw_len == meta.raw_len
            && self.hint.chunks == meta.chunks
    }

    pub(super) fn miss(mut self) {
        self.settled = true;
        record_commit_hint_prefetch("miss");
    }

    pub(super) async fn finish(mut self) -> Result<SpeculativeValue, Error> {
        self.settled = true;
        record_commit_hint_prefetch("hit");
        self.aux.finish().await
    }
}

impl Drop for Speculation<'_> {
    fn drop(&mut self) {
        if !self.settled {
            record_commit_hint_prefetch("discard");
        }
    }
}

pub(super) enum LivePrefetch<'a> {
    Cached { commit: CommitVersion, value: Bytes },
    Speculate(Speculation<'a>),
}

pub(super) async fn race_prefetch<T>(
    main: impl Future<Output = Result<T, Error>>,
    prefetch: &mut Option<LivePrefetch<'_>>,
) -> Result<T, Error> {
    let aux = match prefetch.as_mut() {
        Some(LivePrefetch::Speculate(spec)) => Some(&mut spec.aux),
        Some(LivePrefetch::Cached { .. }) | None => None,
    };
    race_aux(main, aux).await
}

pub(super) fn kv_from_meta(key: &Bytes, meta: &KeyValueMeta, value: Bytes) -> KeyValue {
    KeyValue {
        key: key.clone(),
        value,
        create_revision: meta.create_rev,
        mod_revision: meta.mod_rev,
        version: meta.version,
        lease: meta.lease,
    }
}

pub(super) async fn read_version_value(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    commit: CommitVersion,
) -> Result<KeyValue, Error> {
    let (header, value) = read_chunks(tx, layout, key, commit, ChunkScan::NeedHeader).await?;
    let header = header.expect("header scan produces ValueHeader");
    let meta = header
        .view(commit, codec.to_revision(commit))
        .expect("header scan rejects tombstones");
    Ok(kv_from_meta(key, &meta, value))
}

fn check_last_chunk(header: &ValueHeader, last_chunk: i64, key: &[u8]) -> Result<(), Error> {
    if (header.chunks as i64) <= last_chunk {
        return Err(Error::data_loss("unexpected value chunk", key));
    }
    if (header.chunks as i64) != last_chunk + 1 {
        return Err(Error::data_loss("missing value chunk", key));
    }
    Ok(())
}

pub(super) async fn read_historical(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    revision: i64,
    fetch_value: bool,
) -> Result<Option<KeyValue>, Error> {
    record_range_historical_read();
    let (begin, _) = layout.value_range(key);
    let (_, end) = layout.value_version_range(key, codec.to_commit(revision));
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
    let mod_rev = codec.to_revision(commit);
    if chunk < 0 {
        return Err(Error::data_loss("invalid value chunk index", key));
    }
    if chunk == 0 {
        let (header, payload) = ValueHeader::decode_chunk0(row.value(), key)?;
        let Some(meta) = header.view(commit, mod_rev) else {
            return Ok(None);
        };
        if meta.chunks > 1 {
            return Err(Error::data_loss("missing value chunk", key));
        }
        let value = if fetch_value && meta.chunks == 1 {
            Bytes::copy_from_slice(payload)
        } else {
            Bytes::new()
        };
        return Ok(Some(kv_from_meta(key, &meta, value)));
    }
    drop(rows);

    let (header, value) = if fetch_value {
        let (header, value) = read_chunks(tx, layout, key, commit, ChunkScan::NeedHeader).await?;
        (header.expect("header scan produces ValueHeader"), value)
    } else {
        let raw = tx
            .get(&layout.pack_value_key(key, commit, 0), true)
            .await?
            .ok_or_else(|| Error::data_loss("missing chunk0", key))?;
        let (header, _) = ValueHeader::decode_chunk0(&raw, key)?;
        (header, Bytes::new())
    };
    let meta = header
        .view(commit, mod_rev)
        .ok_or_else(|| Error::data_loss("unexpected chunk for tombstone", key))?;
    check_last_chunk(&header, chunk, key)?;
    Ok(Some(kv_from_meta(key, &meta, value)))
}

pub(super) async fn read_value_speculative(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    commit: CommitVersion,
    chunks: u16,
) -> Result<SpeculativeValue, Error> {
    if chunks == 0 {
        return Err(Error::data_loss("invalid speculative chunk count", key));
    }
    if chunks == 1 {
        let raw = tx
            .get(&layout.pack_value_key(key, commit, 0), true)
            .await?
            .ok_or_else(|| Error::data_loss("missing value chunk", key))?;
        let (header, _) = ValueHeader::decode_chunk0(&raw, key)?;
        if header.version == 0 {
            return Err(Error::data_loss("unexpected tombstone in value", key));
        }
        if header.chunks != 1 {
            return Err(Error::data_loss("mismatched value header", key));
        }
        return Ok(SpeculativeValue {
            raw_len: header.raw_len,
            value: Bytes::from_owner(raw).slice(VALUE_HEADER_LEN..),
        });
    }

    let (header, value) = read_chunks(
        tx,
        layout,
        key,
        commit,
        ChunkScan::Speculative {
            chunks: chunks as usize,
        },
    )
    .await?;
    let header = header.expect("speculative scan produces ValueHeader");
    Ok(SpeculativeValue {
        raw_len: header.raw_len,
        value,
    })
}

pub(super) async fn read_value(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    commit: CommitVersion,
    raw_len: usize,
    chunks: usize,
) -> Result<Bytes, Error> {
    if chunks == 0 {
        if raw_len != 0 {
            return Err(Error::data_loss("missing value chunks", key));
        }
        return Ok(Bytes::new());
    }

    if chunks == 1 {
        let raw = tx
            .get(&layout.pack_value_key(key, commit, 0), true)
            .await?
            .ok_or_else(|| Error::data_loss("missing value chunk", key))?;
        let (header, _) = ValueHeader::decode_chunk0(&raw, key)?;
        if header.version == 0 {
            return Err(Error::data_loss("unexpected tombstone in value", key));
        }
        if header.chunks != 1 || header.raw_len as usize != raw_len {
            return Err(Error::data_loss("mismatched value header", key));
        }
        return Ok(Bytes::from_owner(raw).slice(VALUE_HEADER_LEN..));
    }

    let (_, value) = read_chunks(
        tx,
        layout,
        key,
        commit,
        ChunkScan::Header { chunks, raw_len },
    )
    .await?;
    Ok(value)
}

async fn read_chunks(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    commit: CommitVersion,
    scan: ChunkScan,
) -> Result<(Option<ValueHeader>, Bytes), Error> {
    let (mut cursor, stop) = layout.value_version_range(key, commit);
    let initial_limit = match scan {
        ChunkScan::NeedHeader => None,
        ChunkScan::Header { chunks, .. } | ChunkScan::Speculative { chunks } => Some(chunks),
    };
    let mut header = None;
    let mut expected = match scan {
        ChunkScan::NeedHeader | ChunkScan::Speculative { .. } => None,
        ChunkScan::Header { chunks, raw_len } => Some((chunks, raw_len)),
    };
    let mut buffer = BytesMut::new();
    let mut expected_chunk = 0i64;
    let mut received_chunks = 0usize;

    loop {
        let limit = initial_limit.map(|cap| expected.map_or(cap, |(c, _)| c) - received_chunks);
        record_range_get_range();
        let batch = tx
            .get_range(
                &RangeOption {
                    limit,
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
            let (_, _, chunk) = layout.unpack_value_key(row.key())?;
            if expected_chunk == 0 {
                if chunk != 0 {
                    return Err(Error::data_loss("missing value header", key));
                }
                let (decoded, payload) = ValueHeader::decode_chunk0(row.value(), key)?;
                if decoded.version == 0 {
                    return Err(Error::data_loss("unexpected tombstone in value", key));
                }
                match scan {
                    ChunkScan::Header {
                        chunks: exp_chunks,
                        raw_len: exp_len,
                    } => {
                        if decoded.chunks as usize != exp_chunks
                            || decoded.raw_len as usize != exp_len
                        {
                            return Err(Error::data_loss("mismatched value header", key));
                        }
                    }
                    ChunkScan::Speculative { chunks: exp_chunks } => {
                        if decoded.chunks as usize != exp_chunks {
                            return Err(Error::data_loss("mismatched value header", key));
                        }
                        expected = Some((decoded.chunks as usize, decoded.raw_len as usize));
                        header = Some(decoded.clone());
                    }
                    ChunkScan::NeedHeader => {
                        expected = Some((decoded.chunks as usize, decoded.raw_len as usize));
                        header = Some(decoded.clone());
                    }
                }
                if decoded.chunks > 0 {
                    let raw_len = decoded.raw_len as usize;
                    if raw_len <= VALUE_CACHE_MAX_BYTES {
                        buffer.reserve(raw_len);
                    }
                    buffer.extend_from_slice(payload);
                    received_chunks += 1;
                }
                expected_chunk = 1;
            } else {
                let (chunks, raw_len) = expected.expect("chunk0 initialized expected header");
                if received_chunks >= chunks || chunk != expected_chunk {
                    return Err(Error::data_loss("unexpected value chunk", key));
                }
                let expected_len = if received_chunks + 1 < chunks {
                    CHUNK_SIZE
                } else {
                    raw_len - received_chunks * CHUNK_SIZE
                };
                if row.value().len() != expected_len {
                    return Err(Error::data_loss("invalid chunk length", key));
                }
                buffer.extend_from_slice(row.value());
                expected_chunk += 1;
                received_chunks += 1;
            }
        }
        let (chunks, _) = expected.expect("nonempty batch initialized expected header");
        if received_chunks >= chunks || !batch.more() {
            break;
        }
        cursor = continue_key(batch.last().expect("nonempty value batch").key()).to_vec();
    }

    let (chunks, raw_len) =
        expected.ok_or_else(|| Error::data_loss("missing value header", key))?;
    if received_chunks != chunks {
        return Err(Error::data_loss("missing value chunk", key));
    }
    if buffer.len() != raw_len {
        return Err(Error::data_loss("invalid chunk length", key));
    }

    Ok((header, buffer.freeze()))
}
