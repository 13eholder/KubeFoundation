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
    for (recreated, expected) in [(false, false), (true, true)] {
        let mut batch = ReclaimBatch::new(FDB_BATCH_TX_BYTES - 700);
        for (rev, op, prev) in [
            (1, OP_PUT, 0),
            (2, OP_DELETE, 1),
            (3, OP_PUT, 0),
            (4, OP_PUT, 3),
            (5, OP_DELETE, 4),
        ] {
            assert!(
                batch.try_add(commit(rev), change(key, op, prev)),
                "revision {rev}"
            );
        }
        if recreated {
            assert!(batch.try_add(commit(6), change(key, OP_PUT, 0)));
        }

        let fits = batch.try_add(commit(7), change(b"b\0c", OP_PUT, 1));

        assert_eq!(fits, expected, "recreated {recreated}");
    }
}

#[test]
fn test_reclaim_budget_boundary() {
    for (remaining, expected) in [(520, true), (519, false)] {
        let mut batch = ReclaimBatch::new(FDB_BATCH_TX_BYTES - remaining);
        assert!(batch.try_add(commit(2), change(b"a", OP_PUT, 1)));

        let fits = batch.try_add(commit(3), change(b"b", OP_PUT, 1));

        assert_eq!(fits, expected, "remaining {remaining}");
    }
}

#[test]
fn test_reclaim_rejected_change_preserves_budget() {
    let mut batch = ReclaimBatch::new(FDB_BATCH_TX_BYTES - 520);
    assert!(batch.try_add(commit(2), change(b"a", OP_PUT, 1)));

    let deletion = batch.try_add(commit(3), change(b"a", OP_DELETE, 2));
    let other = batch.try_add(commit(4), change(b"b", OP_PUT, 1));
    let extra = batch.try_add(commit(5), change(b"c", OP_PUT, 1));

    assert!(!deletion);
    assert!(other);
    assert!(!extra);
}

#[test]
fn test_reclaim_oversized_first_change() {
    let mut batch = ReclaimBatch::new(FDB_BATCH_TX_BYTES);

    let first = batch.try_add(commit(2), change(b"a", OP_DELETE, 1));
    let second = batch.try_add(commit(3), change(b"b", OP_DELETE, 1));

    assert!(first);
    assert!(!second);
}
