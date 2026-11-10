use bytes::Bytes;
use kubefoundation_core::value::{ChunkAssembly, MAX_CHUNKS, MAX_VALUE_BYTES, plan};

#[test]
fn plan_boundaries() {
    assert_eq!(plan(0).unwrap().chunks, 1);
    assert_eq!(plan(1).unwrap().chunks, 1);
    assert_eq!(plan(1024).unwrap().chunks, 1);
    assert_eq!(plan(1025).unwrap().chunks, 2);
    assert_eq!(plan(MAX_VALUE_BYTES).unwrap().chunks, MAX_CHUNKS);
    assert!(plan(MAX_VALUE_BYTES + 1).is_err());
}

#[test]
fn payload_len_boundaries() {
    let l = plan(0).unwrap();
    assert_eq!(l.payload_len(0), 0);
    let l = plan(1).unwrap();
    assert_eq!(l.payload_len(0), 1);
    let l = plan(1025).unwrap();
    assert_eq!(l.payload_len(0), 1024);
    assert_eq!(l.payload_len(1), 1);
    let l = plan(MAX_VALUE_BYTES).unwrap();
    assert_eq!(l.payload_len(0), 1024);
    assert_eq!(l.payload_len(MAX_CHUNKS - 1), 1024);
}

#[test]
fn assembly_roundtrip_empty_and_full() {
    let mut a = ChunkAssembly::new(plan(0).unwrap());
    a.push(0, Bytes::new()).unwrap();
    assert_eq!(a.finish().unwrap(), Bytes::new());

    let l = plan(2048).unwrap();
    let mut a = ChunkAssembly::new(l);
    a.push(0, Bytes::from(vec![1u8; 1024])).unwrap();
    a.push(1, Bytes::from(vec![2u8; 1024])).unwrap();
    let v = a.finish().unwrap();
    assert_eq!(v.len(), 2048);
    assert_eq!(&v[0..4], &[1, 1, 1, 1]);
    assert_eq!(&v[2044..2048], &[2, 2, 2, 2]);
}

#[test]
fn assembly_rejects_missing_duplicate_and_bad_length() {
    let l = plan(3).unwrap();
    let a = ChunkAssembly::new(l);
    assert!(a.finish().is_err());
    let mut a = ChunkAssembly::new(l);
    a.push(0, Bytes::from(vec![0u8; 3])).unwrap();
    a.push(0, Bytes::from(vec![0u8; 3])).unwrap_err();

    let mut a = ChunkAssembly::new(plan(1025).unwrap());
    a.push(0, Bytes::from(vec![0u8; 10])).unwrap();
    a.push(1, Bytes::from(vec![0u8; 1])).unwrap();
    assert!(a.finish().is_err());
}
