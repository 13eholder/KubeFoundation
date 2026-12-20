// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use foundationdb::tuple::Versionstamp;

use super::{
    CHUNK_SIZE, ChangeRecord, LATEST_RECORD_LEN, LEADER_STATE_ACTIVE, LEADER_STATE_VACANT,
    LatestRecord, Layout, LeaderEpochRecord, LeaseRecord, MAX_KEY_BYTES, Meta, OP_DELETE, OP_PUT,
    ValueHeader, WRITE_BARRIER_SLOTS, check_bound_len, check_key_len,
};
use crate::Error;
use crate::command::{Event, EventType, KeyValue, estimated_event_bytes, event_bytes};
use crate::mvcc::estimate_put_tx_bytes;
use crate::rev::{CommitVersion, RevisionCodec};

#[test]
fn test_lease_record_codec() {
    let key = b"lease-key";
    for (revoking, flag) in [(false, 0u8), (true, 1u8)] {
        let record = LeaseRecord {
            expire_at_ms: 1_700_000_060_000,
            revoking,
        };
        let encoded = record.encode();
        let mut expected = [0u8; 9];
        expected[..8].copy_from_slice(&1_700_000_060_000i64.to_le_bytes());
        expected[8] = flag;
        assert_eq!(encoded, expected);
        assert_eq!(LeaseRecord::decode(&encoded, key).unwrap(), record);
    }
    assert!(matches!(
        LeaseRecord::decode(&[0u8; 8], key),
        Err(Error::DataLoss(_))
    ));
    let mut bad_flag = [0u8; 9];
    bad_flag[8] = 2;
    assert!(matches!(
        LeaseRecord::decode(&bad_flag, key),
        Err(Error::DataLoss(_))
    ));
}

#[test]
fn test_leader_epoch_record_validation() {
    let epoch_key = Meta::LeaderEpoch.name().as_bytes();
    let epoch = LeaderEpochRecord {
        epoch: 0x0102_0304_0506_0708,
        owner: [7; 16],
        lease_ms: 6000,
        state: LEADER_STATE_ACTIVE,
    };
    let encoded_epoch = epoch.encode();
    assert_eq!(
        LeaderEpochRecord::decode(&encoded_epoch, epoch_key).unwrap(),
        epoch
    );
    let vacant = LeaderEpochRecord {
        state: LEADER_STATE_VACANT,
        ..epoch
    };
    assert_eq!(
        LeaderEpochRecord::decode(&vacant.encode(), epoch_key).unwrap(),
        vacant
    );
    assert!(matches!(
        LeaderEpochRecord::decode(&encoded_epoch[..encoded_epoch.len() - 1], epoch_key),
        Err(Error::DataLoss(_))
    ));
    let mut bad_state = encoded_epoch;
    *bad_state.last_mut().unwrap() = 2;
    assert!(matches!(
        LeaderEpochRecord::decode(&bad_state, epoch_key),
        Err(Error::DataLoss(_))
    ));
}

#[test]
fn test_change_value_and_latest_codec() {
    let layout = Layout::new(42);
    let commit = CommitVersion::from_vs10(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

    let change = ChangeRecord {
        op: OP_PUT,
        prev_commit: commit,
        value_len: 128,
        prev_value_len: 64,
        key: Bytes::from_static(b"/registry/pods/p1"),
    };
    let encoded_change = change.encode();
    assert_eq!(encoded_change.len(), 27 + change.key.len());
    assert_eq!(
        ChangeRecord::decode(&encoded_change, b"chg").unwrap(),
        change
    );
    let delete_change = ChangeRecord {
        op: OP_DELETE,
        prev_commit: commit,
        value_len: 0,
        prev_value_len: 64,
        key: Bytes::from_static(b"/registry/pods/p1"),
    };
    assert_eq!(
        ChangeRecord::decode(&delete_change.encode(), b"chg").unwrap(),
        delete_change
    );
    let empty_create_change = ChangeRecord {
        op: OP_PUT,
        prev_commit: CommitVersion::ZERO,
        value_len: 0,
        prev_value_len: 0,
        key: Bytes::from_static(b"/registry/pods/p1"),
    };
    assert_eq!(
        ChangeRecord::decode(&empty_create_change.encode(), b"chg").unwrap(),
        empty_create_change
    );

    let empty_prev_change = ChangeRecord {
        prev_commit: commit,
        ..empty_create_change.clone()
    };
    assert_eq!(empty_create_change.prev_value_len(), None);
    assert_eq!(empty_prev_change.prev_value_len(), Some(0));

    let event_cases = [
        (&change, false),
        (&change, true),
        (&delete_change, false),
        (&delete_change, true),
        (&empty_create_change, false),
        (&empty_create_change, true),
        (&empty_prev_change, true),
    ];
    for (rec, need_prev) in event_cases {
        let prev_kv = need_prev
            .then(|| rec.prev_value_len())
            .flatten()
            .map(|len| KeyValue {
                key: rec.key.clone(),
                create_revision: 1,
                mod_revision: 1,
                version: 1,
                value: Bytes::from(vec![b'p'; len]),
                lease: 0,
            });
        let event = Event {
            kind: if rec.op == OP_PUT {
                EventType::Put
            } else {
                EventType::Delete
            },
            kv: KeyValue {
                key: rec.key.clone(),
                create_revision: 1,
                mod_revision: 2,
                version: 2,
                value: Bytes::from(vec![b'v'; rec.value_len as usize]),
                lease: 0,
            },
            prev_kv,
        };
        let prev = need_prev.then(|| rec.prev_value_len()).flatten();
        assert_eq!(
            estimated_event_bytes(rec.key.len(), rec.value_len as usize, prev),
            event_bytes(&event)
        );
    }

    let bad_changes = [
        ChangeRecord {
            op: 0,
            ..change.clone()
        },
        ChangeRecord {
            op: OP_DELETE,
            ..change.clone()
        },
        ChangeRecord {
            op: OP_DELETE,
            value_len: 0,
            prev_commit: CommitVersion::ZERO,
            prev_value_len: 0,
            ..change.clone()
        },
        ChangeRecord {
            prev_commit: CommitVersion::ZERO,
            ..change.clone()
        },
        ChangeRecord {
            op: OP_DELETE,
            value_len: 0,
            key: Bytes::new(),
            ..change.clone()
        },
    ];
    for bad in bad_changes {
        assert!(matches!(
            ChangeRecord::decode(&bad.encode(), b"chg"),
            Err(Error::DataLoss(_))
        ));
    }
    let mut trailing = encoded_change;
    trailing.push(0);
    assert!(matches!(
        ChangeRecord::decode(&trailing, b"chg"),
        Err(Error::DataLoss(_))
    ));

    let key = b"/registry/pods/p1".as_slice();
    let (begin, end) = layout.value_version_range(key, commit);
    let mut previous = end;
    for chunk in [0, 1, 2, 255, 256, u16::MAX - 1] {
        let packed = layout.pack_value_key(key, commit, chunk);
        assert!(begin < packed && packed < previous);
        assert_eq!(
            layout.unpack_value_key(&packed).unwrap(),
            (Bytes::from_static(key), commit, chunk)
        );
        previous = packed;
    }
    for index in [1i64, i64::MIN, -65_536] {
        let packed = layout
            .value
            .pack(&(key, Versionstamp::complete(*commit.as_vs10(), 0), index));
        assert!(matches!(
            layout.unpack_value_key(&packed),
            Err(Error::DataLoss(_))
        ));
    }

    let bad_val_key = layout.value.pack(&(
        b"/registry/pods/p1".as_slice(),
        Versionstamp::complete(*commit.as_vs10(), 1),
        0i64,
    ));
    assert!(matches!(
        layout.unpack_value_key(&bad_val_key),
        Err(Error::DataLoss(_))
    ));

    let bad_lease_key =
        layout
            .lease
            .pack(&(2i64, 1234i64, Versionstamp::complete(*commit.as_vs10(), 1)));
    assert!(matches!(
        layout.unpack_lease_expiry_key(&bad_lease_key),
        Err(Error::DataLoss(_))
    ));

    let valid_attach = layout.pack_lease_attachment_key(commit, b"/registry/pods/p1");
    assert_eq!(
        layout
            .unpack_lease_attachment_key(commit, &valid_attach)
            .unwrap(),
        Bytes::from_static(b"/registry/pods/p1")
    );
    let empty_attach = layout.pack_lease_attachment_key(commit, b"");
    assert!(matches!(
        layout.unpack_lease_attachment_key(commit, &empty_attach),
        Err(Error::DataLoss(_))
    ));
    let over_attach = layout.pack_lease_attachment_key(commit, &vec![b'k'; MAX_KEY_BYTES + 1]);
    assert!(matches!(
        layout.unpack_lease_attachment_key(commit, &over_attach),
        Err(Error::DataLoss(_))
    ));

    let chg_key = layout
        .change
        .pack(&(Versionstamp::complete(*commit.as_vs10(), 7),));
    assert_eq!(layout.unpack_change_key(&chg_key).unwrap(), (commit, 7));
    assert!(matches!(
        layout.unpack_change_key(b"corrupt-change-key"),
        Err(Error::DataLoss(_))
    ));
    let (wb_begin, wb_end) = layout.write_barrier_range();
    for slot in [0, WRITE_BARRIER_SLOTS - 1] {
        let key = layout.pack_write_barrier_key(slot);
        assert!(key.as_slice() >= wb_begin.as_slice() && key.as_slice() < wb_end.as_slice());
    }

    let header = ValueHeader {
        chunks: 1,
        raw_len: 5,
        create_rev: 100,
        version: 3,
        lease: 99,
    };
    let chunk0 = header.encode_chunk0(b"hello");
    let (decoded_hdr, payload) = ValueHeader::decode_chunk0(&chunk0, b"vh").unwrap();
    assert_eq!(decoded_hdr, header);
    assert_eq!(payload, b"hello");
    assert!(matches!(
        ValueHeader::decode_chunk0(&chunk0[..chunk0.len() - 6], b"vh"),
        Err(Error::DataLoss(_))
    ));
    assert!(matches!(
        ValueHeader::decode_chunk0(&chunk0[..chunk0.len() - 1], b"vh"),
        Err(Error::DataLoss(_))
    ));
    let bad_tombstone = ValueHeader::tombstone().encode_chunk0(b"x");
    assert!(matches!(
        ValueHeader::decode_chunk0(&bad_tombstone, b"vh"),
        Err(Error::DataLoss(_))
    ));
    let bad_chunks = ValueHeader {
        chunks: 2,
        raw_len: 5,
        ..header.clone()
    }
    .encode_chunk0(b"hello");
    assert!(matches!(
        ValueHeader::decode_chunk0(&bad_chunks, b"vh"),
        Err(Error::DataLoss(_))
    ));

    let empty_live = ValueHeader {
        chunks: 0,
        raw_len: 0,
        create_rev: 0,
        version: 1,
        lease: 0,
    };
    let empty_chunk0 = empty_live.encode_chunk0(&[]);
    assert_eq!(empty_chunk0.len(), 30);
    let (decoded_empty, empty_payload) = ValueHeader::decode_chunk0(&empty_chunk0, b"vh").unwrap();
    assert_eq!(decoded_empty, empty_live);
    assert!(empty_payload.is_empty());

    let latest = LatestRecord {
        mod_commit: commit,
        header: header.clone(),
    };
    let versionstamped = latest.encode_versionstamped();
    let offset_pos = versionstamped.len() - 4;
    assert_eq!(offset_pos, 40);
    let offset = u32::from_le_bytes(versionstamped[offset_pos..].try_into().unwrap()) as usize;
    assert_eq!(offset, 0);
    assert_eq!(
        &versionstamped[offset..offset + 10],
        CommitVersion::PLACEHOLDER.as_vs10()
    );
    let mut stamped = versionstamped[..offset_pos].to_vec();
    stamped[offset..offset + 10].copy_from_slice(commit.as_vs10());
    assert_eq!(LatestRecord::decode(&stamped, b"lat").unwrap(), latest);
    assert!(matches!(
        LatestRecord::decode(&stamped[..stamped.len() - 1], b"lat"),
        Err(Error::DataLoss(_))
    ));
    assert!(matches!(
        LatestRecord::decode(&[0u8; LATEST_RECORD_LEN], b"lat"),
        Err(Error::DataLoss(_))
    ));
    let placeholder_latest = LatestRecord {
        mod_commit: CommitVersion::PLACEHOLDER,
        header: header.clone(),
    };
    assert!(matches!(
        LatestRecord::decode(&placeholder_latest.encode(), b"lat"),
        Err(Error::DataLoss(_))
    ));
    let corrupt_latest_cases = [
        ValueHeader {
            chunks: 1,
            raw_len: 5,
            ..ValueHeader::tombstone()
        },
        ValueHeader {
            lease: 1,
            ..ValueHeader::tombstone()
        },
        ValueHeader {
            create_rev: 10,
            ..ValueHeader::tombstone()
        },
        ValueHeader {
            version: -1,
            chunks: 0,
            raw_len: 0,
            create_rev: 0,
            lease: 0,
        },
        ValueHeader {
            chunks: 0,
            raw_len: 5,
            ..empty_live.clone()
        },
        ValueHeader {
            chunks: 1,
            raw_len: 0,
            ..empty_live.clone()
        },
        ValueHeader {
            chunks: 2,
            raw_len: 5,
            ..header.clone()
        },
        ValueHeader {
            lease: -1,
            ..header.clone()
        },
        ValueHeader {
            create_rev: -1,
            version: 2,
            ..header.clone()
        },
        ValueHeader {
            create_rev: 100,
            version: 1,
            ..header.clone()
        },
        ValueHeader {
            create_rev: 0,
            version: 2,
            ..header
        },
    ];
    for bad_header in corrupt_latest_cases {
        let bad_latest = LatestRecord {
            mod_commit: commit,
            header: bad_header,
        };
        assert!(matches!(
            LatestRecord::decode(&bad_latest.encode(), b"lat"),
            Err(Error::DataLoss(_))
        ));
    }
}

#[test]
fn test_revision_codec_bounds() {
    let base = 1_000_000i64;
    let codec = RevisionCodec::new(base);
    let max_delta = (1i64 << 47) - 2;
    let max_rev = codec.max_revision(base + max_delta);
    assert!(max_rev > 0);
    assert!(max_rev.checked_add(1).is_some());
    let vs = codec.to_commit(max_rev);
    assert_eq!(codec.to_revision(vs), max_rev);
}

#[test]
#[should_panic(expected = "revision must be non-negative")]
fn test_revision_codec_negative() {
    let codec = RevisionCodec::new(1_000_000);
    let _ = codec.to_commit(-1);
}

#[test]
#[should_panic(expected = "revision codec version space exhausted")]
fn test_revision_codec_exhausted() {
    let base = 1_000_000i64;
    let codec = RevisionCodec::new(base);
    let _ = codec.max_revision(base + (1i64 << 47) - 1);
}

#[test]
#[should_panic(expected = "revision codec version space exhausted")]
fn test_revision_codec_precedes_base() {
    let codec = RevisionCodec::new(1_000_000);
    let _ = codec.max_revision(999_999);
}

#[test]
fn test_storage_key_budget() {
    let layout = Layout::new(u64::MAX);
    let key = vec![0; MAX_KEY_BYTES / 2];
    let commit = CommitVersion::from_vs10(&[1; 10]);
    let bound = super::storage_key_len_upper_bound(MAX_KEY_BYTES);
    for packed in [
        layout.pack_latest_key(&key),
        layout.pack_value_versionstamped_key(&key, u16::MAX),
        layout.pack_lease_attachment_key(commit, &key),
        layout.value_version_range(&key, commit).1,
        layout.pack_counter_key(&key),
    ] {
        assert!(packed.len() <= bound);
    }
    assert!(layout.pack_change_versionstamped_key(u16::MAX).len() <= super::STORAGE_KEY_OVERHEAD);
    assert!(
        layout.pack_write_barrier_key(WRITE_BARRIER_SLOTS - 1).len() <= super::STORAGE_KEY_OVERHEAD
    );
    let change = ChangeRecord {
        op: OP_PUT,
        prev_commit: commit,
        value_len: 1,
        prev_value_len: 0,
        key: Bytes::from(key),
    };
    assert_eq!(
        change.encode().len(),
        ChangeRecord::FIXED_BYTES + change.key.len()
    );
}

#[test]
fn test_key_and_put_budget_bounds() {
    let exact_key = vec![b'k'; MAX_KEY_BYTES];
    assert_eq!(check_key_len(&exact_key).unwrap(), MAX_KEY_BYTES);
    assert!(matches!(
        check_key_len(&vec![b'k'; MAX_KEY_BYTES + 1]),
        Err(Error::Invalid("key is too large"))
    ));
    assert!(matches!(
        check_key_len(&vec![0u8; MAX_KEY_BYTES / 2 + 1]),
        Err(Error::Invalid("key is too large"))
    ));

    let mut cursor_bound = exact_key.clone();
    cursor_bound.push(0);
    assert!(check_bound_len(&cursor_bound).is_ok());
    cursor_bound.push(b'a');
    assert!(matches!(
        check_bound_len(&cursor_bound),
        Err(Error::Invalid("key is too large"))
    ));

    assert!(estimate_put_tx_bytes(b"k", CHUNK_SIZE * 2) > CHUNK_SIZE * 2);
    assert!(estimate_put_tx_bytes(&exact_key, 1024) > estimate_put_tx_bytes(b"k", 1024));
}
