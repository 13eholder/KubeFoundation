// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::layout::OP_PUT;

fn commit(revision: u8) -> CommitVersion {
    let mut raw = [0u8; 10];
    raw[7] = revision;
    CommitVersion::from_vs10(&raw)
}

fn change(key: &'static [u8], op: u8, previous: u8) -> ChangeRecord {
    ChangeRecord {
        op,
        prev_commit: commit(previous),
        value_len: 0,
        prev_value_len: 0,
        key: Bytes::from_static(key),
    }
}

#[test]
fn test_reclaim_recreation_budget() {
    let key = b"a\0b";
    let bound = storage_key_len_upper_bound(4);
    let clear = Tx::cost_clear_range(bound, bound);
    let latest = Tx::cost_read_conflict(bound) + Tx::cost_clear(bound);
    let mut batch = ReclaimBatch::new(FDB_BATCH_TX_BYTES - clear - latest);
    assert!(batch.try_add(commit(1), change(key, OP_PUT, 0)));
    assert!(batch.try_add(commit(2), change(key, OP_DELETE, 1)));
    assert!(batch.try_add(commit(3), change(key, OP_PUT, 0)));
    assert!(batch.try_add(commit(4), change(key, OP_PUT, 3)));
    assert!(batch.try_add(commit(5), change(key, OP_DELETE, 4)));
    assert!(!batch.try_add(commit(6), change(b"b\0c", OP_PUT, 1)));
    assert!(batch.try_add(commit(7), change(key, OP_PUT, 0)));
    assert!(batch.try_add(commit(8), change(b"b\0c", OP_PUT, 1)));
}

#[test]
fn test_reclaim_budget_boundary() {
    let bound = storage_key_len_upper_bound(1);
    let clear = Tx::cost_clear_range(bound, bound);
    let mut batch = ReclaimBatch::new(FDB_BATCH_TX_BYTES - 2 * clear);
    assert!(batch.try_add(commit(2), change(b"a", OP_PUT, 1)));
    for _ in 0..2 {
        assert!(!batch.try_add(commit(3), change(b"a", OP_DELETE, 2)));
    }
    assert!(batch.try_add(commit(4), change(b"b", OP_PUT, 1)));
    assert!(!batch.try_add(commit(5), change(b"c", OP_PUT, 1)));

    let mut first = ReclaimBatch::new(FDB_BATCH_TX_BYTES);
    assert!(first.try_add(commit(2), change(b"a", OP_DELETE, 1)));
    assert!(!first.try_add(commit(3), change(b"b", OP_DELETE, 1)));
}
