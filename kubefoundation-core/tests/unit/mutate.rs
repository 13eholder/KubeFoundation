use bytes::Bytes;
use kubefoundation_core::fdb::Mutation;
use kubefoundation_core::layout::{LRecord, Layout, V_HEADER_LEN, VHeader};
use kubefoundation_core::rev::{CommitVersion, RevisionCodec};
use kubefoundation_core::store::MAX_WRITE_TX_BYTES;
use kubefoundation_core::value::MAX_VALUE_BYTES;

fn staged_size(layout: &Layout, key: &[u8], value_len: usize) -> usize {
    let key = Bytes::copy_from_slice(key);
    let value = Bytes::from(vec![0u8; value_len]);
    let mutations = layout
        .stage_put(&key, &value, &[0; 16], None, RevisionCodec::new(0))
        .unwrap();
    mutations.iter().map(Mutation::size).sum()
}

#[test]
fn test_write_bytes_budget() {
    let layout = Layout::new(b"pre".to_vec());
    assert!(staged_size(&layout, b"/registry/pods/a", 1024) < MAX_WRITE_TX_BYTES);
    assert!(staged_size(&layout, b"/registry/pods/a", MAX_VALUE_BYTES) < MAX_WRITE_TX_BYTES);
}

#[test]
fn test_write_bytes_over_budget() {
    let layout = Layout::new(b"pre".to_vec());
    let key = vec![b'a'; 8000];
    assert!(staged_size(&layout, &key, MAX_VALUE_BYTES) > MAX_WRITE_TX_BYTES);
    assert!(staged_size(&layout, b"small", 128) < MAX_WRITE_TX_BYTES);
}

#[test]
fn test_stage_put() {
    let layout = Layout::new(b"pre".to_vec());
    let key = Bytes::from_static(b"/registry/pods/a");
    let mutations = layout
        .stage_put(
            &key,
            &Bytes::from_static(b"hello"),
            &[0xAB; 16],
            None,
            RevisionCodec::new(100),
        )
        .unwrap();
    assert_eq!(mutations.len(), 4);
    match &mutations[0] {
        Mutation::SetVersionstampedKey { value, .. } => {
            assert_eq!(value.len(), V_HEADER_LEN + 5);
            let (header, payload) = VHeader::split_chunk0(value).unwrap();
            assert_eq!(header.version, 1);
            assert!(header.create_self);
            assert_eq!(payload, b"hello");
        }
        other => panic!("expected V chunk, got {other:?}"),
    }
    match &mutations[1] {
        Mutation::SetVersionstampedValue { value, .. } => {
            assert_eq!(value.len(), 60);
            assert_eq!(&value[2..12], &[0xFF; 10]);
            assert_eq!(&value[56..60], &2u32.to_le_bytes());
        }
        other => panic!("expected L record, got {other:?}"),
    }
    match &mutations[3] {
        Mutation::Add { delta, .. } => assert_eq!(*delta, 1),
        other => panic!("expected counter add, got {other:?}"),
    }
}

#[test]
fn test_stage_delete() {
    let layout = Layout::new(b"pre".to_vec());
    let key = Bytes::from_static(b"/registry/pods/a");
    let old = LRecord {
        tombstone: false,
        create_self: false,
        mod_commit: CommitVersion::from_vs10(&[7; 10]),
        create_rev: 5,
        version: 3,
        lease: 0,
        req_id: [0; 16],
        raw_len: 5,
    };
    let mutations = layout.stage_delete(&key, &[0xCD; 16], &old).unwrap();
    assert_eq!(mutations.len(), 4);
    match &mutations[0] {
        Mutation::SetVersionstampedKey { value, .. } => {
            let (header, payload) = VHeader::split_chunk0(value).unwrap();
            assert_eq!(header.version, 0);
            assert_eq!(header.req_id, [0xCD; 16]);
            assert!(payload.is_empty());
        }
        other => panic!("expected V tombstone, got {other:?}"),
    }
    match &mutations[3] {
        Mutation::Add { delta, .. } => assert_eq!(*delta, -1),
        other => panic!("expected counter add, got {other:?}"),
    }
}
