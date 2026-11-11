use kubefoundation_core::rev::{CommitVersion, RevisionCodec};

fn vs(cv: u64, batch: u16) -> CommitVersion {
    let mut b = [0u8; 10];
    b[0..8].copy_from_slice(&cv.to_be_bytes());
    b[8..10].copy_from_slice(&batch.to_be_bytes());
    CommitVersion::from_vs10(&b)
}

fn vs10(cv: u64, batch: u16) -> [u8; 10] {
    let mut b = [0u8; 10];
    b[0..8].copy_from_slice(&cv.to_be_bytes());
    b[8..10].copy_from_slice(&batch.to_be_bytes());
    b
}

#[test]
fn test_commit_version() {
    let c = vs(0x0102030405060708, 0x0A0B);
    assert_eq!(c.cv(), 0x0102030405060708);
    assert_eq!(c.batch(), 0x0A0B);
}

#[test]
fn test_from_commit() {
    let codec = RevisionCodec::new(100);
    assert_eq!(codec.from_commit(vs(101, 0)).unwrap(), 1 << 16);
    assert_eq!(codec.from_commit(vs(101, 3)).unwrap(), (1 << 16) | 3);
    assert_eq!(
        codec.from_commit(vs(102, 0xFFFF)).unwrap(),
        (2 << 16) | 0xFFFF
    );
}

#[test]
fn test_from_commit_base() {
    let codec = RevisionCodec::new(100);
    assert!(codec.from_commit(vs(100, 1)).is_err());
    assert!(codec.from_commit(vs(99, 1)).is_err());
}

#[test]
fn test_from_commit_overflow() {
    let codec = RevisionCodec::new(0);
    let cv = (i64::MAX as u64) >> 16;
    assert!(codec.from_commit(vs(cv, 0)).is_ok());
    assert!(codec.from_commit(vs(cv + 1, 0)).is_err());
}

#[test]
fn test_read_upper() {
    let codec = RevisionCodec::new(100);
    assert_eq!(codec.read_upper(101).unwrap(), (1 << 16) | 0xFFFF);
    assert_eq!(codec.read_upper(100).unwrap(), 0xFFFF);
}

#[test]
fn test_read_upper_invalid() {
    let codec = RevisionCodec::new(100);
    assert!(codec.read_upper(99).is_err());
    assert!(RevisionCodec::new(0).read_upper(i64::MAX).is_err());
}

#[test]
fn test_from_commit_monotonic() {
    let codec = RevisionCodec::new(10);
    let mut prev = 0;
    for cv in [11u64, 12] {
        for batch in [0u16, 1, 0xFFFF] {
            let r = codec.from_commit(vs(cv, batch)).unwrap();
            assert!(r > prev, "cv={cv} batch={batch}");
            prev = r;
        }
    }
    assert!(codec.from_commit(vs(11, 0xFFFF)).unwrap() < codec.from_commit(vs(12, 0)).unwrap());
}

#[test]
fn test_versionstamp() {
    let codec = RevisionCodec::new(100);
    for (revision, commit) in [
        (0, vs10(100, 0)),
        (0xFFFF, vs10(100, 0xFFFF)),
        (1 << 16, vs10(101, 0)),
        ((1 << 16) | 3, vs10(101, 3)),
        (i64::MAX, vs10(100 + ((i64::MAX as u64) >> 16), 0xFFFF)),
    ] {
        let stamp = codec.versionstamp(revision).unwrap();
        assert_eq!(stamp.as_vs10(), &commit);
    }
    assert!(codec.versionstamp(-1).is_err());
    assert!(RevisionCodec::new(i64::MAX).versionstamp(1 << 16).is_err());
}
