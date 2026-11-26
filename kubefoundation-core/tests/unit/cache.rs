use super::*;

fn make_kv(key: &[u8], val: &[u8], mod_rev: i64) -> KeyValue {
    KeyValue {
        key: Bytes::copy_from_slice(key),
        create_revision: 1,
        mod_revision: mod_rev,
        version: mod_rev,
        value: Bytes::copy_from_slice(val),
        lease: 0,
    }
}

#[test]
fn test_value_cache() {
    let mut cache = ValueCache::new(512);
    let key = Bytes::from_static(b"/registry/pods/p1");

    cache.insert(key.clone(), 1, make_kv(&key, b"v1", 1));
    assert_eq!(cache.get(&key, 1).unwrap().value.as_ref(), b"v1");

    cache.insert(key.clone(), 2, make_kv(&key, b"v2", 2));
    assert!(cache.get(&key, 1).is_none());
    assert_eq!(cache.get(&key, 2).unwrap().value.as_ref(), b"v2");

    cache.remove(&key);
    assert!(cache.get(&key, 2).is_none());

    cache.insert(key.clone(), 3, make_kv(&key, b"v3", 3));
    assert_eq!(cache.get(&key, 3).unwrap().value.as_ref(), b"v3");
    assert!(cache.get(&key, 2).is_none());

    cache.remove(&key);
    assert!(cache.get(&key, 3).is_none());
    cache.insert(key.clone(), 4, make_kv(&key, b"v4", 4));
    assert_eq!(cache.get(&key, 4).unwrap().value.as_ref(), b"v4");
    assert!(cache.get(&key, 3).is_none());

    let medium_val = vec![b'm'; 256];
    cache.insert(key.clone(), 5, make_kv(&key, &medium_val, 5));
    assert_eq!(
        cache.get(&key, 5).unwrap().value.as_ref(),
        medium_val.as_slice()
    );

    let big_val = vec![b'x'; 2048];
    cache.insert(key.clone(), 6, make_kv(&key, &big_val, 6));
    assert!(cache.get(&key, 5).is_none());
    assert!(cache.get(&key, 6).is_none());

    for idx in 0..10usize {
        let k = Bytes::from(format!("/registry/pods/s-{idx}"));
        let rev = 10 + idx as i64;
        cache.insert(k.clone(), rev, make_kv(&k, &[b'a'; 120], rev));
    }
    assert!(cache.used_bytes <= cache.capacity_bytes);
    assert!(cache.fifo.len() <= cache.entries.len().saturating_mul(2).max(64));
}
