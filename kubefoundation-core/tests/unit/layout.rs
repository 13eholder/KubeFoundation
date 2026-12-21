// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use foundationdb::tuple::{Subspace, Versionstamp};

use super::{
    ChangeRecord, LATEST_RECORD_LEN, LEADER_STATE_ACTIVE, LEADER_STATE_VACANT, LatestRecord,
    Layout, LeaderEpochRecord, LeaseRecord, MAX_KEY_BYTES, OP_DELETE, OP_PUT, ValueHeader,
    WRITE_BARRIER_SLOTS, check_bound_len, check_key_len,
};
use crate::Error;
use crate::rev::{CommitVersion, RevisionCodec};

fn commit() -> CommitVersion {
    CommitVersion::from_vs10(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
}

fn header() -> ValueHeader {
    ValueHeader {
        chunks: 1,
        raw_len: 5,
        create_rev: 100,
        version: 3,
        lease: 99,
    }
}

fn put_change() -> ChangeRecord {
    ChangeRecord {
        op: OP_PUT,
        prev_commit: commit(),
        value_len: 128,
        prev_value_len: 64,
        key: Bytes::from_static(b"k"),
    }
}

#[test]
fn test_lease_record_codec() {
    let key = b"lease-key";
    for (revoking, flag) in [(false, 0u8), (true, 1u8)] {
        let record = LeaseRecord { revoking };
        let encoded = record.encode();
        assert_eq!(encoded, [flag]);
        assert_eq!(LeaseRecord::decode(&encoded, key).unwrap(), record);
    }
    for invalid in [&[][..], &[2], &[0; 9]] {
        assert!(matches!(
            LeaseRecord::decode(invalid, key),
            Err(Error::DataLoss(_))
        ));
    }
}

#[test]
fn test_election_keys() {
    let layout = Layout::new(42);

    let epoch = layout.leader_epoch_key();
    let heartbeat = layout.leader_heartbeat_key();

    assert_eq!(epoch, b"\x15*\x15\x05\x02leader_epoch\0");
    assert_eq!(heartbeat, b"\x15*\x15\x05\x02leader_heartbeat\0");
}

fn leader(state: u8) -> LeaderEpochRecord {
    LeaderEpochRecord {
        epoch: 0x0102_0304_0506_0708,
        owner: [7; 16],
        lease_ms: 6000,
        state,
    }
}

#[test]
fn test_leader_epoch_record_codec() {
    for (state, tag) in [(LEADER_STATE_ACTIVE, 1), (LEADER_STATE_VACANT, 0)] {
        let epoch = leader(state);
        let bytes = [
            8, 7, 6, 5, 4, 3, 2, 1, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 0x70, 0x17, 0,
            0, 0, 0, 0, 0, tag,
        ];

        let encoded = epoch.encode();
        let decoded = LeaderEpochRecord::decode(&bytes, b"leader_epoch").unwrap();

        assert_eq!(encoded, bytes);
        assert_eq!(decoded, epoch);
    }
}

#[test]
fn test_leader_epoch_record_invalid() {
    let bad = leader(2).encode();
    let truncated = leader(LEADER_STATE_ACTIVE).encode();
    for bytes in [&truncated[..32], &bad] {
        let result = LeaderEpochRecord::decode(bytes, b"leader_epoch");

        assert!(matches!(result, Err(Error::DataLoss(_))), "{bytes:?}");
    }
}

#[test]
fn test_change_record_codec() {
    let change = put_change();
    let bytes = [
        1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 128, 0, 0, 0, 64, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, b'k',
    ];

    let encoded = change.encode();
    let decoded = ChangeRecord::decode(&bytes, b"chg").unwrap();

    assert_eq!(encoded, bytes);
    assert_eq!(decoded, change);
}

#[test]
fn test_change_previous_value() {
    let delete = ChangeRecord {
        op: OP_DELETE,
        value_len: 0,
        ..put_change()
    };
    let create = ChangeRecord {
        prev_commit: CommitVersion::ZERO,
        value_len: 0,
        prev_value_len: 0,
        ..put_change()
    };
    let update = ChangeRecord {
        prev_commit: commit(),
        ..create.clone()
    };
    for (change, prev) in [(delete, Some(64)), (create, None), (update, Some(0))] {
        let encoded = change.encode();

        let decoded = ChangeRecord::decode(&encoded, b"chg").unwrap();

        assert_eq!(decoded, change);
        assert_eq!(decoded.prev_value_len(), prev);
    }
}

#[test]
fn test_change_record_invalid() {
    let change = put_change();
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
    let mut cases: Vec<_> = bad_changes.iter().map(ChangeRecord::encode).collect();
    let mut trailing = change.encode();
    trailing.push(0);
    cases.push(trailing);
    for bytes in cases {
        let result = ChangeRecord::decode(&bytes, b"chg");

        assert!(matches!(result, Err(Error::DataLoss(_))), "{bytes:?}");
    }
}

#[test]
fn test_value_key_chunk_order() {
    let layout = Layout::new(42);
    let commit = commit();
    let key = b"/registry/pods/p1".as_slice();
    let (begin, end) = layout.value_version_range(key, commit);
    let mut previous = end;
    for chunk in [0, 1, 2, 255, 256, u16::MAX - 1, u16::MAX] {
        let packed = layout.pack_value_key(key, commit, chunk);
        assert!(begin < packed && packed < previous);
        assert_eq!(
            layout.unpack_value_key(&packed).unwrap(),
            (Bytes::from_static(key), commit, chunk)
        );
        previous = packed;
    }
}

#[test]
fn test_value_key_invalid() {
    let layout = Layout::new(42);
    let root = Subspace::from(42u64);
    for (index, user) in [(1i64, 0), (i64::MIN, 0), (-65_536, 0), (0, 1)] {
        let stamp = Versionstamp::complete(*commit().as_vs10(), user);
        let packed = root.pack(&(2i64, b"k".as_slice(), stamp, index));

        let result = layout.unpack_value_key(&packed);

        assert!(
            matches!(result, Err(Error::DataLoss(_))),
            "index {index}, user {user}"
        );
    }
}

#[test]
fn test_lease_expiry_key() {
    let layout = Layout::new(42);
    let key = layout.pack_lease_expiry_key(1234, commit());
    let bad = Subspace::from(42u64).pack(&(
        6i64,
        2i64,
        1234i64,
        Versionstamp::complete(*commit().as_vs10(), 1),
    ));

    let valid = layout.unpack_lease_expiry_key(&key);
    let invalid = layout.unpack_lease_expiry_key(&bad);

    assert_eq!(valid.unwrap(), (1234, commit()));
    assert!(matches!(invalid, Err(Error::DataLoss(_))));
}

#[test]
fn test_lease_attachment_key() {
    let layout = Layout::new(42);
    let commit = commit();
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
    assert!(matches!(
        layout.unpack_lease_attachment_key(commit, b"corrupt-attachment-key"),
        Err(Error::DataLoss(_))
    ));
}

#[test]
fn test_change_key_sequence() {
    let layout = Layout::new(42);
    let stamp = Versionstamp::complete(*commit().as_vs10(), 7);
    let key = Subspace::from(42u64).pack(&(3i64, stamp));

    let valid = layout.unpack_change_key(&key);
    let invalid = layout.unpack_change_key(b"corrupt-change-key");

    assert_eq!(valid.unwrap(), (commit(), 7));
    assert!(matches!(invalid, Err(Error::DataLoss(_))));
}

#[test]
fn test_write_barrier_range() {
    let layout = Layout::new(42);
    let (wb_begin, wb_end) = layout.write_barrier_range();
    for slot in [0, WRITE_BARRIER_SLOTS - 1] {
        let key = layout.pack_write_barrier_key(slot);
        assert!(key.as_slice() >= wb_begin.as_slice() && key.as_slice() < wb_end.as_slice());
    }
}

#[test]
fn test_value_header_payload() {
    let header = header();
    let bytes = [
        1, 0, 5, 0, 0, 0, 100, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 99, 0, 0, 0, 0, 0, 0,
        0, b'h', b'e', b'l', b'l', b'o',
    ];

    let encoded = header.encode_chunk0(b"hello");
    let (decoded, payload) = ValueHeader::decode_chunk0(&bytes, b"vh").unwrap();

    assert_eq!(encoded, bytes);
    assert_eq!(decoded, header);
    assert_eq!(payload, b"hello");
}

#[test]
fn test_value_chunk_invalid() {
    let header = header();
    let chunk = header.encode_chunk0(b"hello");
    let bad_tombstone = ValueHeader::tombstone().encode_chunk0(b"x");
    let bad_chunks = ValueHeader {
        chunks: 2,
        ..header
    }
    .encode_chunk0(b"hello");
    for bytes in [&chunk[..29], &chunk[..34], &bad_tombstone, &bad_chunks] {
        let result = ValueHeader::decode_chunk0(bytes, b"vh");

        assert!(matches!(result, Err(Error::DataLoss(_))), "{bytes:?}");
    }
}

fn empty_live() -> ValueHeader {
    ValueHeader {
        chunks: 0,
        raw_len: 0,
        create_rev: 0,
        version: 1,
        lease: 0,
    }
}

#[test]
fn test_empty_value_and_tombstone() {
    for (header, present) in [(empty_live(), true), (ValueHeader::tombstone(), false)] {
        let bytes = header.encode_chunk0(&[]);

        let (decoded, payload) = ValueHeader::decode_chunk0(&bytes, b"vh").unwrap();

        assert_eq!(bytes.len(), 30);
        assert_eq!(decoded, header);
        assert_eq!(decoded.view(commit(), 12).is_some(), present);
        assert!(payload.is_empty());
    }
}

#[test]
fn test_latest_versionstamp() {
    let header = header();
    let expected = [
        255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1, 0, 5, 0, 0, 0, 100, 0, 0, 0, 0, 0, 0,
        0, 3, 0, 0, 0, 0, 0, 0, 0, 99, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    ];
    let mut stamped = expected[..40].to_vec();
    stamped[..10].copy_from_slice(commit().as_vs10());

    let versionstamped = LatestRecord::encode_versionstamped(header.clone());
    let decoded = LatestRecord::decode(&stamped, b"lat").unwrap();

    assert_eq!(versionstamped, expected);
    assert_eq!(
        decoded,
        LatestRecord {
            mod_commit: commit(),
            header
        }
    );
}

#[test]
fn test_latest_commit_invalid() {
    let record = |mod_commit| {
        LatestRecord {
            mod_commit,
            header: header(),
        }
        .encode()
    };
    let valid = record(commit());
    for bytes in [
        &valid[..39],
        &[0u8; LATEST_RECORD_LEN],
        &record(CommitVersion::ZERO),
        &record(CommitVersion::PLACEHOLDER),
    ] {
        let result = LatestRecord::decode(bytes, b"lat");

        assert!(matches!(result, Err(Error::DataLoss(_))), "{bytes:?}");
    }
}

#[test]
fn test_latest_header_invalid() {
    let commit = commit();
    let header = header();
    let empty_live = empty_live();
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

        let result = LatestRecord::decode(&bad_latest.encode(), b"lat");

        assert!(matches!(result, Err(Error::DataLoss(_))), "{bad_latest:?}");
    }
}

#[test]
fn test_revision_codec() {
    let codec = RevisionCodec::new(1_000_000);
    for (revision, bytes) in [
        (0, [0, 0, 0, 0, 0, 0x0f, 0x42, 0x40, 0, 0]),
        (65_535, [0, 0, 0, 0, 0, 0x0f, 0x42, 0x40, 255, 255]),
        (65_536, [0, 0, 0, 0, 0, 0x0f, 0x42, 0x41, 0, 0]),
        (70_196, [0, 0, 0, 0, 0, 0x0f, 0x42, 0x41, 0x12, 0x34]),
    ] {
        let stamp = CommitVersion::from_vs10(&bytes);

        let encoded = codec.to_revision(stamp);
        let decoded = codec.to_commit(revision);

        assert_eq!(encoded, revision);
        assert_eq!(decoded, stamp);
    }
}

#[test]
fn test_revision_codec_bounds() {
    let codec = RevisionCodec::new(1_000_000);
    for (read_version, expected) in [
        (1_000_000, 65_535),
        (1_000_001, 131_071),
        (140_737_489_355_326, 9_223_372_036_854_710_271),
    ] {
        let max = codec.max_revision(read_version);

        assert_eq!(max, expected, "read version {read_version}");
        assert_eq!(codec.to_revision(codec.to_commit(expected)), expected);
    }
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
fn test_key_bounds() {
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
}
