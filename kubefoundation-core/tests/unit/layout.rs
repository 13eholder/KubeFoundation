use bytes::Bytes;
use kubefoundation_core::layout::*;
use kubefoundation_core::rev::CommitVersion;

fn sample_l() -> LRecord {
    LRecord {
        tombstone: false,
        create_self: true,
        mod_commit: CommitVersion::from_vs10(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
        create_rev: 0,
        version: 1,
        lease: 0,
        req_id: [0xAB; 16],
        raw_len: 42,
    }
}

#[test]
fn test_l_record_bytes() {
    let bytes = sample_l().encode();
    assert_eq!(bytes.len(), L_RECORD_LEN);
    assert_eq!(LRecord::decode(&bytes).unwrap(), sample_l());
}

#[test]
fn test_l_versionstamped() {
    let param = sample_l().encode_versionstamped();
    assert_eq!(param.len(), 60);
    assert_eq!(&param[2..12], &[0xFF; 10]);
    assert_eq!(&param[56..60], &2u32.to_le_bytes());
}

#[test]
fn test_v_header_bytes() {
    let h = VHeader {
        chunks: 2,
        raw_len: 1025,
        create_self: false,
        create_rev: 7,
        version: 3,
        lease: 0,
        req_id: [0xCD; 16],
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
        req_id: [1; 16],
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
