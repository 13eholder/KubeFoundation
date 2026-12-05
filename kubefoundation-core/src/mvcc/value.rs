use bytes::{Bytes, BytesMut};

use super::cache::VALUE_CACHE_MAX_BYTES;
use crate::Error;
use crate::command::KeyValue;
use crate::fdb::{RangeOption, StreamingMode, Tx};
use crate::layout::{CHUNK_SIZE, KeyValueMeta, Layout, VALUE_HEADER_LEN, ValueHeader};
use crate::metrics::record_range_get_range;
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

pub(super) async fn read_kv(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    meta: &KeyValueMeta,
    fetch_value: bool,
) -> Result<KeyValue, Error> {
    let value = if fetch_value {
        read_value(
            tx,
            layout,
            key,
            meta.commit,
            meta.raw_len as usize,
            meta.chunks as usize,
        )
        .await?
    } else {
        Bytes::new()
    };
    Ok(kv_from_meta(key, meta, value))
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

pub(super) async fn read_version_value_with_max_chunk(
    tx: &Tx,
    layout: &Layout,
    codec: RevisionCodec,
    key: &Bytes,
    commit: CommitVersion,
    max_chunk: i64,
) -> Result<KeyValue, Error> {
    let (header, value) = read_chunks(tx, layout, key, commit, ChunkScan::NeedHeader).await?;
    let header = header.expect("header scan produces ValueHeader");
    if (header.chunks as i64) <= max_chunk {
        return Err(Error::data_loss("unexpected value chunk", key));
    }
    if (header.chunks as i64) != max_chunk + 1 {
        return Err(Error::data_loss("missing value chunk", key));
    }
    let meta = header
        .view(commit, codec.to_revision(commit))
        .expect("header scan rejects tombstones");
    Ok(kv_from_meta(key, &meta, value))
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
