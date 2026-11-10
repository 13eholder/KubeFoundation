use bytes::Bytes;
use foundationdb::tuple::Versionstamp;
use kubefoundation_core::layout::*;

fn sample_l() -> LRecord {
    LRecord {
        tombstone: false,
        create_self: true,
        mod_commit: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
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
    assert_eq!(bytes.len(), 56);
    let expected = {
        let mut v = Vec::new();
        v.push(2u8);
        v.push(FLAG_L_CREATE_SELF);
        v.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        v.extend_from_slice(&0i64.to_le_bytes());
        v.extend_from_slice(&1i64.to_le_bytes());
        v.extend_from_slice(&0i64.to_le_bytes());
        v.extend_from_slice(&[0xAB; 16]);
        v.extend_from_slice(&42u32.to_le_bytes());
        v
    };
    assert_eq!(bytes.as_slice(), expected.as_slice());
}

#[test]
fn test_l_mutation_param() {
    let param = sample_l().encode_versionstamped_param();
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
    assert_eq!(bytes.len(), 48);
    assert_eq!(bytes[0], 2);
    assert_eq!(bytes[1..3], 2u16.to_le_bytes());
    assert_eq!(bytes[3..7], 1025u32.to_le_bytes());
    assert_eq!(bytes[7], 0);
    assert_eq!(bytes[8..16], 7i64.to_le_bytes());
    assert_eq!(bytes[16..24], 3i64.to_le_bytes());
    assert_eq!(bytes[32..48], [0xCD; 16]);
    assert_eq!(VHeader::decode(&bytes).unwrap(), h);
}

#[test]
fn test_c_record_bytes() {
    let c = CRecord {
        op: OP_PUT,
        prev_tombstone: true,
        prev_commit: [9; 10],
        key: Bytes::from_static(b"/registry/pods/a"),
    };
    let bytes = c.encode();
    assert_eq!(bytes.len(), 17 + 16);
    assert_eq!(bytes[0], 2);
    assert_eq!(bytes[1], OP_PUT);
    assert_eq!(bytes[2], FLAG_C_PREV_TOMBSTONE);
    assert_eq!(&bytes[3..13], &[9; 10]);
    assert_eq!(&bytes[13..17], &16u32.to_le_bytes());
    assert_eq!(CRecord::decode(&bytes).unwrap(), c);
}

#[test]
fn test_layout_keys() {
    let l = Layout::new(b"\x01PRE".to_vec());
    let l1 = l.l_key(b"k");
    assert_eq!(&l1[..4], b"\x01PRE");
    let (begin, stop) = l.l_range(b"", None);
    assert!(begin <= l1 && l1 < stop);
    let (b2, s2) = l.l_range(b"k1", Some(b"k2"));
    assert!(b2 < s2);
}

#[test]
fn test_v_key_roundtrip() {
    let l = Layout::new(b"PRE".to_vec());
    let vs = Versionstamp::complete([7; 10], 0);
    let key = l.v_key(b"/registry/pods/x", vs.clone(), 0);
    let (k, parsed_vs, chunk) = l.unpack_v_key(&key).unwrap();
    assert_eq!(k, Bytes::from_static(b"/registry/pods/x"));
    assert_eq!(parsed_vs, vs);
    assert_eq!(chunk, 0);
}

#[test]
fn test_v_param() {
    let l = Layout::new(b"PRE".to_vec());
    let param = l.v_versionstamped_param(b"key", 2);
    let offset = u32::from_le_bytes(param[param.len() - 4..].try_into().unwrap()) as usize;
    assert_eq!(offset, 11);
    assert_eq!(&param[offset..offset + 10], &[0xFF; 10]);
    assert_eq!(&param[offset + 10..offset + 12], b"\x00\x00");
}

#[test]
fn test_l_decode_corrupt() {
    let mut b = sample_l().encode();
    b[0] = 3;
    assert!(LRecord::decode(&b).is_err());
    let mut b = sample_l().encode();
    b[2..12].fill(0xFF);
    assert!(LRecord::decode(&b).is_err());
    let mut b = sample_l().encode();
    b[28..36].copy_from_slice(&1i64.to_le_bytes());
    assert!(LRecord::decode(&b).is_err());
    let mut l = sample_l();
    l.tombstone = true;
    assert!(LRecord::decode(&l.encode()).is_err());
    let mut l = sample_l();
    l.version = 0;
    assert!(LRecord::decode(&l.encode()).is_err());
    let mut l = sample_l();
    l.create_self = false;
    assert!(LRecord::decode(&l.encode()).is_err());
}

#[test]
fn test_v_header_corrupt() {
    let mut h = VHeader {
        chunks: 1,
        raw_len: 0,
        create_self: false,
        create_rev: 0,
        version: 0,
        lease: 0,
        req_id: [1; 16],
    };
    assert_eq!(VHeader::decode(&h.encode()).unwrap(), h);
    h.chunks = 2;
    assert!(VHeader::decode(&h.encode()).is_err());
    let mut h2 = VHeader {
        chunks: 2,
        raw_len: 1025,
        create_self: true,
        create_rev: 1,
        version: 2,
        lease: 0,
        req_id: [1; 16],
    };
    assert!(VHeader::decode(&h2.encode()).is_err());
    h2.create_rev = 0;
    assert!(VHeader::decode(&h2.encode()).is_ok());
}

#[test]
fn test_fnv1a32() {
    assert_eq!(fnv1a32(b""), 0x811C_9DC5);
    assert_eq!(fnv1a32(b"a"), 0xE40C_292C);
    assert_eq!(fnv1a32(b"some-key"), 0x5193_6373);
    assert_ne!(fnv1a32(b"foo"), fnv1a32(b"bar"));
}

#[test]
fn test_shard() {
    assert_eq!(counter_shard(b"some-key"), 19);
    assert_eq!(c_bucket(b"some-key"), 115);
}

#[test]
fn test_prefix_end() {
    match prefix_end(b"abc") {
        PrefixEnd::At(e) => assert_eq!(e, Bytes::from_static(b"abd")),
        _ => panic!(),
    }
    match prefix_end(b"a\xff") {
        PrefixEnd::At(e) => assert_eq!(e, Bytes::from_static(b"b")),
        _ => panic!(),
    }
    match prefix_end(b"\xff\xff") {
        PrefixEnd::All => {}
        _ => panic!(),
    }
    match prefix_end(b"a\xff\xff") {
        PrefixEnd::At(e) => assert_eq!(e, Bytes::from_static(b"b")),
        _ => panic!(),
    }
}

#[test]
fn test_continue_key() {
    assert_eq!(continue_key(b"ab"), Bytes::from_static(b"ab\x00"));
    assert_eq!(continue_key(b""), Bytes::from_static(b"\x00"));
}

#[test]
fn test_key_size_limit() {
    assert!(ensure_key_size(&vec![0u8; MAX_KEY_BYTES]).is_ok());
    assert!(ensure_key_size(&vec![0u8; MAX_KEY_BYTES + 1]).is_err());
}
