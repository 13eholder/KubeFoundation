use kubefoundation_core::config::Config;

fn yaml(body: &str) -> String {
    format!("listen:\n  client: 127.0.0.1:12379\nfdb:\n  clusterFile: var/fdb.cluster\n{body}")
}

#[test]
fn test_config_load() {
    let cfg = Config::load(&yaml("")).unwrap();
    assert_eq!(cfg.listen_client.to_string(), "127.0.0.1:12379");
    assert_eq!(cfg.cluster_file, "var/fdb.cluster");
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
    let text = "listen:\n  client: 127.0.0.1:12379\nfdb:\n  clusterFile: \"\"\n";
    assert!(Config::load(text).is_err());
}
