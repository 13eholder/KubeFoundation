use bytes::Bytes;
use kubefoundation_core::value::{ChunkAssembly, MAX_CHUNKS, MAX_VALUE_BYTES, plan};

#[test]
fn test_plan() {
    assert_eq!(plan(0).unwrap().chunks, 1);
    assert_eq!(plan(1).unwrap().chunks, 1);
    assert_eq!(plan(1024).unwrap().chunks, 1);
    assert_eq!(plan(1025).unwrap().chunks, 2);
    assert_eq!(plan(MAX_VALUE_BYTES).unwrap().chunks, MAX_CHUNKS);
    assert!(plan(MAX_VALUE_BYTES + 1).is_err());
}

#[test]
fn test_payload_len() {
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
fn test_assembly_roundtrip() {
    let mut a = ChunkAssembly::new(plan(0).unwrap());
    a.push(0, &[]).unwrap();
    assert_eq!(a.finish().unwrap(), Bytes::new());

    let l = plan(2048).unwrap();
    let mut a = ChunkAssembly::new(l);
    a.push(0, &[1u8; 1024]).unwrap();
    a.push(1, &[2u8; 1024]).unwrap();
    let v = a.finish().unwrap();
    assert_eq!(v.len(), 2048);
    assert_eq!(&v[0..4], &[1, 1, 1, 1]);
    assert_eq!(&v[2044..2048], &[2, 2, 2, 2]);
}

#[test]
fn test_assembly_invalid() {
    let l = plan(3).unwrap();
    let a = ChunkAssembly::new(l);
    assert!(a.finish().is_err());
    let mut a = ChunkAssembly::new(l);
    a.push(0, &[0u8; 3]).unwrap();
    assert!(a.push(0, &[0u8; 3]).is_err());

    let mut a = ChunkAssembly::new(plan(1025).unwrap());
    assert!(a.push(1, &[0u8; 1]).is_err());
    assert!(a.push(0, &[0u8; 10]).is_err());
    a.push(0, &[0u8; 1024]).unwrap();
    assert!(a.push(1, &[0u8; 2]).is_err());
    assert!(a.push(2, &[0u8; 1]).is_err());
    assert!(a.finish().is_err());
}
