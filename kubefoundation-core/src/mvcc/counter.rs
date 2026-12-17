// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use crate::Error;
use crate::command::KeySpan;
use crate::fdb::{MutationType, Tx};
use crate::layout::{Layout, decode_i64, encode_i64};

const REGISTRY_ROOT: &[u8] = b"/registry";
const REGISTRY_PREFIX: &[u8] = b"/registry/";
// 除根 `/` 外最多维护 4 级子目录计数（`slashes <= 5`，单次写至多 5 次 Add）：
// - `/registry/`（slashes = 1）
// - `/registry/pods/`、`/registry/nodes/`（slashes = 2）
// - `/registry/pods/<ns>/`（slashes = 3）
// - `/registry/services/specs/<ns>/`、`/registry/<group>/<resource>/<ns>/`（slashes = 4，标准 K8s 最深命名空间前缀）
// 设到 4 级子目录即留 1 级余量并封顶写放大，更深前缀自动回退常规 RangeScan。
const MAX_COUNTER_DEPTH: usize = 4;

pub(super) fn estimate_counter_tx_bytes(key: &[u8], key_len: usize) -> usize {
    if key.starts_with(REGISTRY_PREFIX) {
        Tx::cost_atomic_op(key_len, size_of::<i64>()).saturating_mul(MAX_COUNTER_DEPTH + 1)
    } else {
        0
    }
}

pub(crate) fn counter_target(span: &KeySpan, revision: i64) -> Option<&[u8]> {
    if revision != 0 {
        return None;
    }
    let KeySpan::Range { start, end } = span else {
        return None;
    };
    let start = start.as_ref();
    let end = end.as_ref();
    if !start.starts_with(REGISTRY_PREFIX) {
        return None;
    }
    let stem = start.strip_suffix(b"/")?;
    if end.strip_suffix(b"0")? != stem {
        return None;
    }
    let suffix = &start[REGISTRY_ROOT.len()..];
    let slashes = suffix.iter().filter(|&&b| b == b'/').count();
    (slashes <= MAX_COUNTER_DEPTH + 1).then_some(suffix)
}

pub(super) async fn read_counter(tx: &Tx, layout: &Layout, suffix: &[u8]) -> Result<i64, Error> {
    let key = layout.pack_counter_key(suffix);
    let raw = tx.get(&key, true).await?;
    let count = raw
        .as_deref()
        .map(|raw| decode_i64(raw, &key))
        .transpose()?
        .unwrap_or(0);
    if count < 0 {
        return Err(Error::data_loss("negative counter value", &key));
    }
    Ok(count)
}

pub(super) fn counter_add(tx: &Tx, layout: &Layout, key: &[u8], delta: i64) {
    if !key.starts_with(REGISTRY_PREFIX) {
        return;
    }
    let suffix = &key[REGISTRY_ROOT.len()..];
    let value = encode_i64(delta);
    let mut updated = 0usize;
    for (i, &b) in suffix.iter().enumerate() {
        if b == b'/' {
            tx.atomic_op(
                &layout.pack_counter_key(&suffix[..=i]),
                &value,
                MutationType::Add,
            );
            updated += 1;
            if updated > MAX_COUNTER_DEPTH {
                break;
            }
        }
    }
}
