use bytes::Bytes;
use foundationdb::tuple::Versionstamp;

use super::{
    ChangeRecord, LATEST_HEADER_LEN, LATEST_INLINE_MAX_BYTES, LATEST_MAX_BYTES,
    LEADER_EPOCH_RECORD_LEN, LEADER_HEARTBEAT_RECORD_LEN, LEADER_STATE_ACTIVE, LEADER_STATE_VACANT,
    LEASE_RECORD_LEN, LatestRecord, Layout, LeaderEpochRecord, LeaderHeartbeatRecord, LeaseRecord,
    Meta, OP_DELETE, OP_PUT, VALUE_HEADER_LEN, ValueHeader,
};
use crate::Error;
use crate::rev::{CommitVersion, RevisionCodec};

#[test]
fn test_lease_record_codec() {
    assert_eq!(LEASE_RECORD_LEN, 17);
    let key = b"lease-key";
    for (revoking, flag) in [(false, 0u8), (true, 1u8)] {
        let record = LeaseRecord {
            ttl_secs: 60,
            expire_at_ms: 1_700_000_060_000,
            revoking,
        };
        let encoded = record.encode();
        let mut expected = [0u8; 17];
        expected[..8].copy_from_slice(&60i64.to_le_bytes());
        expected[8..16].copy_from_slice(&1_700_000_060_000i64.to_le_bytes());
        expected[16] = flag;
        assert_eq!(encoded, expected);
        assert_eq!(LeaseRecord::decode(&encoded, key).unwrap(), record);
    }
    assert!(LeaseRecord::decode(&[0u8; 16], key).is_err());
    assert!(LeaseRecord::decode(&[0u8; 9], key).is_err());
    let mut bad_flag = [0u8; 17];
    bad_flag[16] = 2;
    assert!(LeaseRecord::decode(&bad_flag, key).is_err());
}

#[test]
fn test_election_record_codec() {
    let epoch_key = Meta::LeaderEpoch.name().as_bytes();
    let hb_key = Meta::LeaderHeartbeat.name().as_bytes();
    let epoch = LeaderEpochRecord {
        epoch: 0x0102_0304_0506_0708,
        owner: [7; 16],
        lease_ms: 6000,
        state: LEADER_STATE_ACTIVE,
    };
    let encoded_epoch = epoch.encode();
    assert_eq!(encoded_epoch.len(), LEADER_EPOCH_RECORD_LEN);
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
        LeaderEpochRecord::decode(&encoded_epoch[..LEADER_EPOCH_RECORD_LEN - 1], epoch_key),
        Err(Error::DataLoss(_))
    ));
    let mut bad_state = encoded_epoch;
    bad_state[LEADER_EPOCH_RECORD_LEN - 1] = 2;
    assert!(matches!(
        LeaderEpochRecord::decode(&bad_state, epoch_key),
        Err(Error::DataLoss(_))
    ));

    let hb = LeaderHeartbeatRecord { epoch: 5, seq: 9 };
    let encoded_hb = hb.encode();
    assert_eq!(encoded_hb.len(), LEADER_HEARTBEAT_RECORD_LEN);
    assert_eq!(
        LeaderHeartbeatRecord::decode(&encoded_hb, hb_key).unwrap(),
        hb
    );
    assert!(matches!(
        LeaderHeartbeatRecord::decode(&encoded_hb[..LEADER_HEARTBEAT_RECORD_LEN - 1], hb_key),
        Err(Error::DataLoss(_))
    ));
}

#[test]
fn test_change_value_and_latest_codec() {
    let layout = Layout::new(42);
    let commit = CommitVersion::from_vs10(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

    let change = ChangeRecord {
        op: OP_PUT,
        prev_tombstone: false,
        prev_commit: commit,
        key: Bytes::from_static(b"/registry/pods/p1"),
    };
    let encoded_change = change.encode();
    assert_eq!(
        ChangeRecord::decode(&encoded_change, b"chg").unwrap(),
        change
    );
    let mut bad_op = change.clone();
    bad_op.op = 0;
    assert!(matches!(
        ChangeRecord::decode(&bad_op.encode(), b"chg"),
        Err(Error::DataLoss(_))
    ));
    let mut empty_key = change.clone();
    empty_key.op = OP_DELETE;
    empty_key.key = Bytes::new();
    assert!(matches!(
        ChangeRecord::decode(&empty_key.encode(), b"chg"),
        Err(Error::DataLoss(_))
    ));
    let mut trailing = encoded_change.clone();
    trailing.push(0);
    assert!(matches!(
        ChangeRecord::decode(&trailing, b"chg"),
        Err(Error::DataLoss(_))
    ));

    let change_key = layout
        .change
        .pack(&(3i64, Versionstamp::complete(*commit.as_vs10(), 7)));
    assert_eq!(
        layout.unpack_change_key(&change_key).unwrap(),
        (3, commit, 7)
    );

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

    let header = ValueHeader {
        chunks: 1,
        raw_len: 5,
        create_self: false,
        create_rev: 100,
        version: 3,
        lease: 99,
    };
    let encoded_header = header.encode();
    assert_eq!(encoded_header.len(), VALUE_HEADER_LEN);
    assert_eq!(ValueHeader::decode(&encoded_header, b"vh").unwrap(), header);
    assert!(matches!(
        ValueHeader::decode(&encoded_header[..VALUE_HEADER_LEN - 1], b"vh"),
        Err(Error::DataLoss(_))
    ));

    let chunk0 = header.encode_chunk0(b"hello");
    assert_eq!(chunk0.len(), VALUE_HEADER_LEN + 5);
    let (decoded_hdr, payload) = ValueHeader::decode_chunk0(&chunk0, b"vh").unwrap();
    assert_eq!(decoded_hdr, header);
    assert_eq!(payload, b"hello");
    assert!(matches!(
        ValueHeader::decode_chunk0(&chunk0[..VALUE_HEADER_LEN - 1], b"vh"),
        Err(Error::DataLoss(_))
    ));
    assert!(matches!(
        ValueHeader::decode_chunk0(&chunk0[..VALUE_HEADER_LEN + 4], b"vh"),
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

    let latest = LatestRecord {
        mod_commit: commit,
        header: header.clone(),
        inline_value: None,
    };
    let encoded_latest = latest.encode();
    assert_eq!(encoded_latest.len(), LATEST_HEADER_LEN);
    assert_eq!(
        LatestRecord::decode(&encoded_latest, b"lat").unwrap(),
        latest
    );
    let versionstamped = latest.encode_versionstamped();
    assert_eq!(versionstamped.len(), LATEST_HEADER_LEN + 4);
    assert_eq!(&versionstamped[..10], CommitVersion::PLACEHOLDER.as_vs10());
    assert_eq!(&versionstamped[10..41], &encoded_header);
    assert_eq!(&versionstamped[LATEST_HEADER_LEN..], &0u32.to_le_bytes());
    assert!(matches!(
        LatestRecord::decode(&encoded_latest[..LATEST_HEADER_LEN - 1], b"lat"),
        Err(Error::DataLoss(_))
    ));

    let inline_bytes = Bytes::from(vec![0xAB; LATEST_INLINE_MAX_BYTES]);
    let inline_header = ValueHeader {
        chunks: 1,
        raw_len: LATEST_INLINE_MAX_BYTES as u32,
        create_self: true,
        create_rev: 0,
        version: 1,
        lease: 0,
    };
    let inline_latest = LatestRecord {
        mod_commit: commit,
        header: inline_header,
        inline_value: Some(inline_bytes),
    };
    let encoded_inline = inline_latest.encode();
    assert_eq!(encoded_inline.len(), LATEST_MAX_BYTES);
    assert_eq!(
        LatestRecord::decode(&encoded_inline, b"lat").unwrap(),
        inline_latest
    );
    assert!(matches!(
        LatestRecord::decode(&encoded_inline[..LATEST_MAX_BYTES - 1], b"lat"),
        Err(Error::DataLoss(_))
    ));
}

#[test]
fn test_revision_codec_bounds() {
    let base = 1_000_000i64;
    let codec = RevisionCodec::new(base);
    let max_delta = (1i64 << 47) - 2;
    let max_rev = codec.max_revision(base + max_delta);
    assert!(max_rev > 0);
    assert!(max_rev.checked_add(1).is_some());
    let vs = codec.versionstamp(max_rev);
    assert_eq!(codec.to_revision(vs), max_rev);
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
