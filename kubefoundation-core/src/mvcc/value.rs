// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;

use bytes::{Bytes, BytesMut};

use super::cache::{CommitHint, VALUE_CACHE_MAX_BYTES};
use super::{AuxFuture, race_aux};
use crate::Error;
use crate::command::KeyValue;
use crate::fdb::{RangeOption, StreamingMode, Tx, slice_into_bytes};
use crate::layout::{CHUNK_SIZE, KeyValueMeta, Layout, VALUE_HEADER_LEN, ValueHeader};
use crate::metrics::{record_commit_hint_prefetch, record_range_historical_read};
use crate::rev::{CommitVersion, RevisionCodec};

enum ChunkScan {
    Historical(ValueHeader, BytesMut),
    Full { raw_len: usize },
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
            read_value(tx, layout, key, hint.commit, hint.raw_len as usize),
        )
    }

    pub(super) fn matches(&self, meta: &KeyValueMeta) -> bool {
        self.hint.commit == meta.commit && self.hint.raw_len == meta.raw_len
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

/// Reads the latest version of `key` at or before `revision` via a single reverse scan.
///
/// Because `SUB_VALUE` stores `-chunk`, chunk `0` (carrying [`ValueHeader`]) sorts last within
/// its version, allowing a `limit = 1` reverse scan to inspect the header directly.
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
                limit: Some(1),
                reverse: true,
                mode: StreamingMode::Exact,
                ..RangeOption::from((begin.as_slice(), end.as_slice()))
            },
            1,
            true,
        )
        .await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let (_, commit, chunk) = layout.unpack_value_key(row.key())?;
    if chunk != 0 {
        return Err(Error::data_loss("missing value header", key));
    }
    let (header, payload) = ValueHeader::decode_chunk0(row.value(), key)?;
    let Some(meta) = header.view(commit, codec.to_revision(commit)) else {
        return Ok(None);
    };
    let value = if !fetch_value || header.chunks == 0 {
        Bytes::new()
    } else if header.chunks == 1 {
        Bytes::copy_from_slice(payload)
    } else {
        let mut buffer =
            BytesMut::with_capacity((header.raw_len as usize).min(VALUE_CACHE_MAX_BYTES));
        buffer.extend_from_slice(payload);
        // Release the `FdbValues` handle before further `.await` calls.
        drop(rows);
        let (_, value) = read_chunks(
            tx,
            layout,
            key,
            commit,
            ChunkScan::Historical(header, buffer),
        )
        .await?;
        value
    };
    Ok(Some(kv_from_meta(key, &meta, value)))
}

pub(super) async fn read_version(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    commit: CommitVersion,
    raw_len: usize,
) -> Result<(ValueHeader, Bytes), Error> {
    if raw_len > CHUNK_SIZE {
        return read_chunks(tx, layout, key, commit, ChunkScan::Full { raw_len }).await;
    }
    let raw = tx
        .get(&layout.pack_value_key(key, commit, 0), true)
        .await?
        .ok_or_else(|| Error::data_loss("missing value chunk", key))?;
    let (header, _) = ValueHeader::decode_chunk0(&raw, key)?;
    if header.version == 0 {
        return Err(Error::data_loss("unexpected tombstone in value", key));
    }
    if header.raw_len as usize != raw_len {
        return Err(Error::data_loss("mismatched value header", key));
    }
    Ok((header, slice_into_bytes(raw).slice(VALUE_HEADER_LEN..)))
}

pub(super) async fn read_value(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    commit: CommitVersion,
    raw_len: usize,
) -> Result<Bytes, Error> {
    if raw_len == 0 {
        return Ok(Bytes::new());
    }
    let (_, value) = read_version(tx, layout, key, commit, raw_len).await?;
    Ok(value)
}

// Reverse-scans `(key, commit, -chunk)` so chunks arrive in logical `0..chunks` order.
async fn read_chunks(
    tx: &Tx,
    layout: &Layout,
    key: &Bytes,
    commit: CommitVersion,
    scan: ChunkScan,
) -> Result<(ValueHeader, Bytes), Error> {
    let (begin, mut end) = match &scan {
        ChunkScan::Historical(header, _) => (
            layout.pack_value_key(key, commit, header.chunks - 1),
            layout.pack_value_key(key, commit, 0),
        ),
        ChunkScan::Full { .. } => layout.value_version_range(key, commit),
    };
    let (mut header, expected_len, mut buffer, mut received) = match scan {
        ChunkScan::Historical(header, buffer) => (Some(header), None, buffer, 1),
        ChunkScan::Full { raw_len } => (None, Some(raw_len), BytesMut::new(), 0),
    };
    loop {
        let batch = tx
            .get_range(
                &RangeOption {
                    reverse: true,
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await?;
        if batch.is_empty() {
            break;
        }
        for row in batch.iter() {
            let (_, row_commit, chunk) = layout.unpack_value_key(row.key())?;
            if row_commit != commit || usize::from(chunk) != received {
                return Err(Error::data_loss("unexpected value chunk", key));
            }
            if chunk == 0 {
                let (decoded, payload) = ValueHeader::decode_chunk0(row.value(), key)?;
                if decoded.version == 0 {
                    return Err(Error::data_loss("unexpected tombstone in value", key));
                }
                let raw_len = decoded.raw_len as usize;
                if expected_len != Some(raw_len) {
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
