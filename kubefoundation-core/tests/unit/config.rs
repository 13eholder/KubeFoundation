use kubefoundation_core::config::{Config, DEFAULT_MAX_RESPONSE_BYTES};
use kubefoundation_core::layout::MAX_KEY_BYTES;
use kubefoundation_core::value::MAX_VALUE_BYTES;

const MIN: usize = MAX_VALUE_BYTES + MAX_KEY_BYTES + 1024;

fn yaml(body: &str) -> String {
    format!("listen:\n  client: 127.0.0.1:12379\nfdb:\n  clusterFile: var/fdb.cluster\n{body}")
}

#[test]
fn test_config_load() {
    let cfg = Config::load(&yaml(&format!("list:\n  maxResponseBytes: {MIN}\n"))).unwrap();
    assert_eq!(cfg.listen_client.to_string(), "127.0.0.1:12379");
    assert_eq!(cfg.cluster_file, "var/fdb.cluster");
    assert_eq!(cfg.max_response_bytes, MIN);

    let cfg = Config::load(&yaml("")).unwrap();
    assert_eq!(cfg.max_response_bytes, DEFAULT_MAX_RESPONSE_BYTES);
}

#[test]
fn test_unknown_key() {
    assert!(Config::load(&yaml("extra: 1\n")).is_err());
    assert!(
        Config::load(&yaml(
            "listen:\n  client: 127.0.0.1:1\n  admin: 127.0.0.1:2\n"
        ))
        .is_err()
    );
}

#[test]
fn test_invalid_values() {
    assert!(Config::load(&yaml(&format!("list:\n  maxResponseBytes: {}\n", MIN - 1))).is_err());
    let text = "listen:\n  client: 127.0.0.1:12379\nfdb:\n  clusterFile: \"\"\nlist: {}\n";
    assert!(Config::load(text).is_err());
}
