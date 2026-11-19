use bytes::{Bytes, BytesMut};

use crate::Error;
use crate::command::KeyValue;
use crate::fdb::{RangeOption, StreamingMode, Tx};
use crate::layout::{KeyValueMeta, Layout};
use crate::rev::CommitVersion;
use crate::util::continue_key;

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
        return Ok(Bytes::new());
    }

    if chunks == 1 {
        let chunk = tx
            .get(&layout.pack_value_key(key, commit, 1), true)
            .await?
            .ok_or_else(|| Error::data_loss("missing value chunk", key))?;
        if chunk.len() != raw_len {
            return Err(Error::data_loss("invalid chunk length", key));
        }
        return Ok(Bytes::from_owner(chunk));
    }

    let mut buffer = BytesMut::with_capacity(raw_len);
    let mut remaining = chunks;
    let (mut cursor, stop) = layout.value_chunks_range(key, commit, 1);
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
