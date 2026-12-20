// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;

use bytes::{Bytes, BytesMut};

use super::cache::{CommitHint, VALUE_CACHE_MAX_BYTES};
use super::{AuxFuture, race_aux};
use crate::Error;
use crate::command::KeyValue;
use crate::fdb::{FdbValues, KeySelector, RangeOption, StreamingMode, Tx};
use crate::layout::{CHUNK_SIZE, KeyValueMeta, Layout, VALUE_HEADER_LEN, ValueHeader};
use crate::metrics::{record_commit_hint_prefetch, record_range_historical_read};
use crate::rev::{CommitVersion, RevisionCodec};

enum ChunkScan {
    NeedHeader,
    Historical(FdbValues, ValueHeader),
    Header { chunks: usize, raw_len: usize },
}

pub(super) struct Speculation<'a> {
    hint: CommitHint,
    aux: AuxFuture<'a, Result<Bytes, Error>>,
    settled: bool,
}

impl<'a> Speculation<'a> {
    pub(super) fn new(
        hint: CommitHint,
        fut: impl Future<Output = Result<Bytes, Error>> + Send + 'a,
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
            read_value(
                tx,
                layout,
                key,
                hint.commit,
                hint.raw_len as usize,
                hint.chunks as usize,
            ),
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

    pub(super) async fn finish(mut self) -> Result<Bytes, Error> {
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
    let meta = header
        .view(commit, codec.to_revision(commit))
        .expect("header scan rejects tombstones");
    Ok(kv_from_meta(key, &meta, value))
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
    let rows = tx
        .get_range(
            &RangeOption {
                limit: Some(2),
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
    if chunk != 0 {
        return Err(Error::data_loss("missing value header", key));
    }
    let (header, payload) = ValueHeader::decode_chunk0(row.value(), key)?;
    if fetch_value && header.chunks > 1 {
        let (header, value) =
            read_chunks(tx, layout, key, commit, ChunkScan::Historical(rows, header)).await?;
        let meta = header
            .view(commit, codec.to_revision(commit))
            .expect("nonempty value");
        return Ok(Some(kv_from_meta(key, &meta, value)));
    }
    let (begin, _) = layout.value_version_range(key, commit);
    let partial = rows.len() == 1 && rows.more();
    if let Some(next) = rows.get(1) {
        if header.chunks <= 1 {
            if next.key() >= begin.as_slice() {
                return Err(Error::data_loss("unexpected value chunk", key));
            }
        } else if next.key() != layout.pack_value_key(key, commit, 1)
            || next.value().len() != (header.raw_len as usize - CHUNK_SIZE).min(CHUNK_SIZE)
        {
            return Err(Error::data_loss("invalid second value chunk", key));
        }
    } else if header.chunks > 1 && !partial {
        return Err(Error::data_loss("missing value chunk", key));
    }
    let value = if fetch_value && header.chunks == 1 {
        Bytes::copy_from_slice(payload)
    } else {
        Bytes::new()
    };
    if partial || header.chunks > 1 {
        drop(rows);
        if partial && header.chunks > 1 {
            let prev = KeySelector::last_less_than(layout.pack_value_key(key, commit, 0));
            if tx.snapshot_key(&prev).await?.as_ref()
                != layout.pack_value_key(key, commit, 1).as_slice()
            {
                return Err(Error::data_loss("missing value chunk", key));
            }
        }
        let expected = layout.pack_value_key(key, commit, header.chunks.saturating_sub(1));
        let last = tx
            .snapshot_key(&KeySelector::first_greater_or_equal(begin))
            .await?;
        if last.as_ref() != expected.as_slice() {
            return Err(Error::data_loss("mismatched last value chunk", key));
        }
    }
    Ok(header
        .view(commit, codec.to_revision(commit))
        .map(|meta| kv_from_meta(key, &meta, value)))
}

async fn read_single_chunk(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    commit: CommitVersion,
) -> Result<(u32, Bytes), Error> {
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
    Ok((
        header.raw_len,
        Bytes::from_owner(raw).slice(VALUE_HEADER_LEN..),
    ))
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
        let (actual_len, value) = read_single_chunk(tx, layout, key, commit).await?;
        if actual_len as usize != raw_len {
            return Err(Error::data_loss("mismatched value header", key));
        }
        return Ok(value);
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
) -> Result<(ValueHeader, Bytes), Error> {
    let (begin, mut end) = layout.value_version_range(key, commit);
    let (mut first, mut header, expected) = match scan {
        ChunkScan::NeedHeader => (None, None, None),
        ChunkScan::Historical(rows, header) => (Some(rows), Some(header), None),
        ChunkScan::Header { chunks, raw_len } => (None, None, Some((chunks, raw_len))),
    };
    let mut buffer = BytesMut::new();
    let mut received = 0usize;
    loop {
        let batch = match first.take() {
            Some(batch) => batch,
            None => {
                tx.get_range(
                    &RangeOption {
                        reverse: true,
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((begin.as_slice(), end.as_slice()))
                    },
                    1,
                    true,
                )
                .await?
            }
        };
        if batch.is_empty() {
            break;
        }
        for row in batch.iter() {
            let (_, row_commit, chunk) = layout.unpack_value_key(row.key())?;
            if row_commit != commit || usize::from(chunk) != received {
                return Err(Error::data_loss("unexpected value chunk", key));
            }
            if chunk == 0 {
                let (decoded, payload) = match header.take() {
                    Some(known) => (known, &row.value()[VALUE_HEADER_LEN..]),
                    None => ValueHeader::decode_chunk0(row.value(), key)?,
                };
                if decoded.version == 0 {
                    return Err(Error::data_loss("unexpected tombstone in value", key));
                }
                let chunks = usize::from(decoded.chunks);
                let raw_len = decoded.raw_len as usize;
                if expected.is_some_and(|expected| expected != (chunks, raw_len)) {
                    return Err(Error::data_loss("mismatched value header", key));
                }
                header = Some(decoded);
                if raw_len <= VALUE_CACHE_MAX_BYTES {
                    buffer.reserve(raw_len);
                }
                buffer.extend_from_slice(payload);
            } else {
                let header = header.as_ref().expect("chunk0 initialized header");
                if chunk >= header.chunks {
                    return Err(Error::data_loss("unexpected value chunk", key));
                }
                let len = (header.raw_len as usize - buffer.len()).min(CHUNK_SIZE);
                if row.value().len() != len {
                    return Err(Error::data_loss("invalid chunk length", key));
                }
                buffer.extend_from_slice(row.value());
            }
            received += 1;
        }
        if !batch.more() {
            break;
        }
        end = batch.last().expect("nonempty value batch").key().to_vec();
    }
    let header = header.ok_or_else(|| Error::data_loss("missing value header", key))?;
    if received != usize::from(header.chunks.max(1)) || buffer.len() != header.raw_len as usize {
        return Err(Error::data_loss("missing value chunk", key));
    }
    Ok((header, buffer.freeze()))
}
