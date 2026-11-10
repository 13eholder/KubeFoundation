use kubefoundation_core::layout::Layout;
use kubefoundation_core::store::{MAX_WRITE_TX_BYTES, check_write_bytes, estimate_write_bytes};
use kubefoundation_core::value::MAX_VALUE_BYTES;

#[test]
fn write_bytes_estimate_within_budget_for_normal_writes() {
    let layout = Layout::new(b"pre".to_vec());
    assert!(estimate_write_bytes(&layout, b"/registry/pods/a", 1024).unwrap() < MAX_WRITE_TX_BYTES);
    assert!(
        estimate_write_bytes(&layout, b"/registry/pods/a", MAX_VALUE_BYTES).unwrap()
            < MAX_WRITE_TX_BYTES
    );
}

#[test]
fn write_bytes_precheck_rejects_huge_key_with_big_value() {
    let layout = Layout::new(b"pre".to_vec());
    let key = vec![b'a'; 8000];
    assert!(estimate_write_bytes(&layout, &key, MAX_VALUE_BYTES).unwrap() > MAX_WRITE_TX_BYTES);
    assert!(check_write_bytes(&layout, &key, MAX_VALUE_BYTES).is_err());
    assert!(check_write_bytes(&layout, b"small", 128).is_ok());
}
