use bytes::{Bytes, BytesMut};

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
}

pub(super) async fn read_kv(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    meta: &KeyValueMeta,
    inline_value: Option<&Bytes>,
    fetch_value: bool,
) -> Result<KeyValue, Error> {
    let value = if !fetch_value {
        Bytes::new()
    } else if let Some(inline) = inline_value {
        inline.clone()
    } else {
        read_value(
            tx,
            layout,
            key,
            meta.commit,
            meta.raw_len as usize,
            meta.chunks as usize,
        )
        .await?
    };
    Ok(KeyValue {
        key: key.clone(),
        value,
        create_revision: meta.create_rev,
        mod_revision: meta.mod_rev,
        version: meta.version,
        lease: meta.lease,
    })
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
    Ok(KeyValue {
        key: key.clone(),
        value,
        create_revision: meta.create_rev,
        mod_revision: meta.mod_rev,
        version: meta.version,
        lease: meta.lease,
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
        ChunkScan::Header { chunks, .. } => Some(chunks),
    };
    let mut header = None;
    let mut expected = match scan {
        ChunkScan::NeedHeader => None,
        ChunkScan::Header { chunks, raw_len } => Some((chunks, raw_len)),
    };
    let mut buffer = BytesMut::new();
    let mut expected_chunk = 0i64;
    let mut received_chunks = 0usize;

    loop {
        let limit = initial_limit.map(|_| expected.map_or(0, |(c, _)| c) - received_chunks);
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
                match expected {
                    Some((exp_chunks, exp_len)) => {
                        if decoded.chunks as usize != exp_chunks
                            || decoded.raw_len as usize != exp_len
                        {
                            return Err(Error::data_loss("mismatched value header", key));
                        }
                    }
                    None => {
                        expected = Some((decoded.chunks as usize, decoded.raw_len as usize));
                        header = Some(decoded.clone());
                    }
                }
                if decoded.chunks > 0 {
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
