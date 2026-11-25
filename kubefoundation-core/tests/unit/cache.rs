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
    let cache = ValueCache::new(16 * 512);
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

    let big_val = vec![b'x'; 2048];
    cache.insert(key.clone(), 5, make_kv(&key, &big_val, 5));
    assert!(cache.get(&key, 4).is_none());
    assert!(cache.get(&key, 5).is_none());

    let mut same_shard_keys = Vec::new();
    let target_shard = shard_index(&key);
    for i in 0..500usize {
        let k = Bytes::from(format!("/registry/pods/s-{i}"));
        if shard_index(&k) == target_shard {
            same_shard_keys.push(k);
            if same_shard_keys.len() >= 10 {
                break;
            }
        }
    }
    for (idx, k) in same_shard_keys.iter().enumerate() {
        let rev = 10 + idx as i64;
        cache.insert(k.clone(), rev, make_kv(k, &[b'a'; 120], rev));
    }
    let shard = cache.shards[target_shard].lock().unwrap();
    assert!(shard.used_bytes <= cache.shard_cap);
    assert!(shard.fifo.len() <= shard.entries.len().saturating_mul(2).max(64));
}
