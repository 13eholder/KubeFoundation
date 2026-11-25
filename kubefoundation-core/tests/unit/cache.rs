use super::*;
use crate::rev::RevisionCodec;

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
    let codec = RevisionCodec::new(0);
    let cache = ValueCache::new(16 * 512);
    let key = Bytes::from_static(b"/registry/pods/p1");
    let c1 = codec.versionstamp(1);
    let c2 = codec.versionstamp(2);
    let c3 = codec.versionstamp(3);

    cache.insert(key.clone(), c1, make_kv(&key, b"v1", 1));
    assert_eq!(cache.get(&key, c1).unwrap().value.as_ref(), b"v1");

    cache.insert(key.clone(), c2, make_kv(&key, b"v2", 2));
    assert!(cache.get(&key, c1).is_none());
    assert_eq!(cache.get(&key, c2).unwrap().value.as_ref(), b"v2");

    cache.remove(&key);
    assert!(cache.get(&key, c2).is_none());

    cache.insert(key.clone(), c3, make_kv(&key, b"v3", 3));
    assert_eq!(cache.get(&key, c3).unwrap().value.as_ref(), b"v3");

    let big_val = vec![b'x'; 2048];
    cache.insert(
        key.clone(),
        codec.versionstamp(4),
        make_kv(&key, &big_val, 4),
    );
    assert!(cache.get(&key, c3).is_none());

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
        let c = codec.versionstamp(10 + idx as i64);
        cache.insert(k.clone(), c, make_kv(k, &[b'a'; 120], 10 + idx as i64));
    }
    let shard = cache.shards[target_shard].lock().unwrap();
    assert!(shard.used_bytes <= cache.shard_cap);
    assert!(shard.fifo.len() <= shard.entries.len().saturating_mul(2).max(64));
}
