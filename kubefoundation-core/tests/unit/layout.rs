use bytes::Bytes;
use kubefoundation_core::{
    C_HEADER_LEN, CRecord, CommitVersion, L_RECORD_LEN, LEASE_RECORD_LEN, LRecord, Layout,
    LeaseRecord, OP_PUT, REQ_RECEIPT_LEN, ReqKind, V_HEADER_LEN, VHeader, c_bucket, continue_key,
    decode_i64, decode_u64, encode_i64, encode_u64, fnv1a32, resource_of,
};

fn sample_l() -> LRecord {
    LRecord {
        tombstone: false,
        create_self: true,
        mod_commit: CommitVersion::from_vs10(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
        create_rev: 0,
        version: 1,
        lease: 0,
        raw_len: 42,
    }
}

#[test]
fn test_l_record_bytes() {
    assert_eq!(L_RECORD_LEN, 40);
    assert_eq!(LEASE_RECORD_LEN, 9);
    assert_eq!(REQ_RECEIPT_LEN, 10);
    let bytes = sample_l().encode();
    assert_eq!(bytes.len(), L_RECORD_LEN);
    assert_eq!(LRecord::decode(&bytes).unwrap(), sample_l());
}

#[test]
fn test_l_versionstamped() {
    let param = sample_l().encode_versionstamped();
    assert_eq!(param.len(), 44);
    assert_eq!(&param[2..12], &[0xFF; 10]);
    assert_eq!(&param[40..44], &2u32.to_le_bytes());
}

#[test]
fn test_v_header_bytes() {
    assert_eq!(V_HEADER_LEN, 31);
    let h = VHeader {
        chunks: 2,
        raw_len: 1025,
        create_self: false,
        create_rev: 7,
        version: 3,
        lease: 0,
    };
    let bytes = h.encode();
    assert_eq!(bytes.len(), V_HEADER_LEN);
    assert_eq!(VHeader::decode(&bytes).unwrap(), h);
}

#[test]
fn test_c_record_bytes() {
    let c = CRecord {
        op: OP_PUT,
        prev_tombstone: true,
        prev_commit: CommitVersion::from_vs10(&[9; 10]),
        key: Bytes::from_static(b"/registry/pods/a"),
    };
    let bytes = c.encode();
    assert_eq!(bytes.len(), C_HEADER_LEN + 16);
    assert_eq!(bytes[0], OP_PUT);
    assert_eq!(CRecord::decode(&bytes).unwrap(), c);
    assert!(CRecord::decode(&bytes[..bytes.len() - 1]).is_err());
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(CRecord::decode(&trailing).is_err());
    let mut unknown = bytes;
    unknown[0] = 3;
    assert!(CRecord::decode(&unknown).is_err());
}

#[test]
fn test_layout_keys() {
    let l = Layout::new(7);
    let l1 = l.pack_l_key(b"k");
    let (begin, stop) = l.l_range(b"", None);
    assert!(begin <= l1 && l1 < stop);
    let (b2, s2) = l.l_range(b"k1", Some(b"k2"));
    assert!(b2 < s2);
    assert_eq!(l1, Layout::new(7).pack_l_key(b"k"));
    assert_ne!(l1, Layout::new(8).pack_l_key(b"k"));
}

#[test]
fn test_v_key_roundtrip() {
    let l = Layout::new(7);
    let vs = CommitVersion::from_vs10(&[7; 10]);
    let key = l.pack_v_key(b"/registry/pods/x", vs, 0);
    let (k, parsed_vs, chunk) = l.unpack_v_key(&key).unwrap();
    assert_eq!(k, Bytes::from_static(b"/registry/pods/x"));
    assert_eq!(parsed_vs, vs);
    assert_eq!(chunk, 0);
}

#[test]
fn test_v_versionstamped_key() {
    let l = Layout::new(7);
    let param = l.pack_v_versionstamped_key(b"key", 2);
    let offset = u32::from_le_bytes(param[param.len() - 4..].try_into().unwrap()) as usize;
    assert_eq!(&param[offset..offset + 10], &[0xFF; 10]);
    assert_eq!(&param[offset + 10..offset + 12], b"\x00\x00");
    assert!(offset + 10 <= param.len() - 4);
}

#[test]
fn test_l_decode_truncated() {
    let b = sample_l().encode();
    assert!(LRecord::decode(&b[..L_RECORD_LEN - 1]).is_err());
}

#[test]
fn test_v_header_truncated() {
    let h = VHeader {
        chunks: 2,
        raw_len: 1025,
        create_self: false,
        create_rev: 7,
        version: 3,
        lease: 0,
    };
    let b = h.encode();
    assert!(VHeader::decode(&b[..V_HEADER_LEN - 1]).is_err());
}

#[test]
fn test_resource_of() {
    assert_eq!(resource_of(b"/registry/pods/pod-1"), Some("pods"));
    assert_eq!(resource_of(b"/registry/pods/"), Some("pods"));
    assert_eq!(resource_of(b"/registry/pods"), None);
    assert_eq!(resource_of(b"/registry/"), None);
    assert_eq!(resource_of(b"/other/x/y"), None);
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions/crd-1"),
        Some("apiextensions.k8s.io/customresourcedefinitions")
    );
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions"),
        None
    );
    assert_eq!(
        resource_of(b"/registry/apiextensions.k8s.io/customresourcedefinitions/"),
        Some("apiextensions.k8s.io/customresourcedefinitions")
    );
    assert_eq!(
        resource_of(b"/registry/events.k8s.io/events/evt"),
        Some("events.k8s.io/events")
    );
    assert_eq!(resource_of(b"/registry/\xFF/name"), None);
    assert_eq!(resource_of(b"/registry/group.io/\xFF/name"), None);
    assert_eq!(resource_of(b"/registry/pods/\xFF"), Some("pods"));
}

#[test]
fn test_int_codec() {
    assert_eq!(decode_i64(&encode_i64(-7)).unwrap(), -7);
    assert_eq!(decode_u64(&encode_u64(7)).unwrap(), 7);
    assert!(decode_i64(&[0u8; 7]).is_err());
    assert!(decode_u64(&[]).is_err());
}

#[test]
fn test_fnv1a32() {
    assert_eq!(fnv1a32(b""), 0x811C_9DC5);
    assert_eq!(fnv1a32(b"a"), 0xE40C_292C);
    assert_eq!(fnv1a32(b"some-key"), 0x5193_6373);
    assert_ne!(fnv1a32(b"foo"), fnv1a32(b"bar"));
}

#[test]
fn test_c_bucket() {
    assert_eq!(c_bucket(b"some-key"), 115);
}

#[test]
fn test_continue_key() {
    assert_eq!(continue_key(b"ab"), Bytes::from_static(b"ab\x00"));
    assert_eq!(continue_key(b""), Bytes::from_static(b"\x00"));
}

#[test]
fn test_lease_record_bytes() {
    let record = LeaseRecord {
        expire_at_ms: 0x0102_0304_0506_0708,
        expiring: false,
    };
    let bytes = [8, 7, 6, 5, 4, 3, 2, 1, 0];
    assert_eq!(record.encode(), bytes);
    assert_eq!(LeaseRecord::decode(&bytes).unwrap(), record);
    let expiring = LeaseRecord {
        expiring: true,
        ..record
    };
    let mut expiring_bytes = bytes;
    expiring_bytes[8] = 1;
    assert_eq!(expiring.encode(), expiring_bytes);
    assert_eq!(LeaseRecord::decode(&expiring.encode()).unwrap(), expiring);
    assert!(LeaseRecord::decode(&bytes[..8]).is_err());
    assert!(LeaseRecord::decode(&[0; 10]).is_err());
    let mut invalid = bytes;
    invalid[8] = 2;
    assert!(LeaseRecord::decode(&invalid).is_err());
}

#[test]
fn test_expiry_key_order() {
    let layout = Layout::new(7);
    let commit = CommitVersion::from_vs10(&[1; 10]);
    let earlier = layout.pack_expiry_key(255, commit);
    let later = layout.pack_expiry_key(256, commit);
    assert!(earlier < later);
    let (begin, end) = layout.expiry_range(255);
    assert!(begin <= earlier && earlier < end && end <= later);
    assert_eq!(layout.unpack_expiry_key(&later).unwrap(), (256, commit));
    let attachment = layout.pack_attachment_key(commit, b"a\0b");
    assert_eq!(
        layout.unpack_attachment_key(commit, &attachment).unwrap(),
        Bytes::from_static(b"a\0b")
    );
    assert_eq!(
        layout.pack_expiry_versionstamped_key(256),
        [
            0x15, 7, 0x15, 6, 0x15, 2, 0x16, 1, 0, 0x33, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0, 0, 10, 0, 0, 0,
        ]
    );
}

#[test]
fn test_lease_value_metadata() {
    let mut record = sample_l();
    record.lease = 0x0102_0304_0506_0708;
    assert_eq!(&record.encode()[28..36], &[8, 7, 6, 5, 4, 3, 2, 1]);
    assert_eq!(record.view(42).unwrap().lease, record.lease);
    let header = VHeader {
        version: 1,
        lease: record.lease,
        ..VHeader::tombstone()
    };
    assert_eq!(&header.encode()[23..31], &[8, 7, 6, 5, 4, 3, 2, 1]);
    assert_eq!(
        header.view(record.mod_commit, 42).unwrap().lease,
        record.lease
    );
}

#[test]
fn test_req_key_order() {
    let layout = Layout::new(7);
    let g0 = layout.pack_req_key(ReqKind::Grant, 1, 0);
    let g1 = layout.pack_req_key(ReqKind::Grant, 1, 1);
    let g255 = layout.pack_req_key(ReqKind::Grant, 1, 255);
    let g256 = layout.pack_req_key(ReqKind::Grant, 1, 256);
    let gmax = layout.pack_req_key(ReqKind::Grant, 1, u64::MAX);
    let g_next_member = layout.pack_req_key(ReqKind::Grant, 2, 0);
    let cas0 = layout.pack_req_key(ReqKind::Cas, 1, 0);

    assert!(g0 < g1 && g1 < g255 && g255 < g256 && g256 < gmax && gmax < g_next_member);
    assert!(g_next_member < cas0);

    let (begin_zero, end_zero) = layout.req_clear_range(ReqKind::Grant, 1, 0);
    assert!(begin_zero < end_zero && end_zero == g0);

    let (begin, end) = layout.req_clear_range(ReqKind::Grant, 2, 256);
    assert!(begin <= g0 && gmax < end && end == layout.pack_req_key(ReqKind::Grant, 2, 256));
    assert!(end <= layout.pack_req_key(ReqKind::Grant, 2, 256));
    assert!(cas0 >= end);

    let (cas_begin, cas_end) = layout.req_clear_range(ReqKind::Cas, 1, 1);
    assert!(cas_begin <= cas0 && cas0 < cas_end && gmax < cas_begin);
}
