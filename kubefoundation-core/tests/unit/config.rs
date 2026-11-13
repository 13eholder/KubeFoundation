use kubefoundation_core::config::Config;

fn config(identity: &str, extra: &str) -> String {
    format!(
        "{identity}\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\nclusterFile = 'var/fdb.cluster'\n{extra}"
    )
}

#[test]
fn test_config_load() {
    let cfg = Config::load(&config("cluster_id = 42", "")).unwrap();
    assert_eq!(cfg.cluster_id, 42);
    assert_eq!(cfg.listen_client.to_string(), "127.0.0.1:12379");
    assert_eq!(cfg.cluster_file, "var/fdb.cluster");
}

#[test]
fn test_unknown_key() {
    assert!(Config::load(&config("cluster_id = 42\nextra = 1", "")).is_err());
    assert!(Config::load(&config("cluster_id = 42", "extra = 1")).is_err());
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = '127.0.0.1:1'\nadmin = '127.0.0.1:2'\n[fdb]\nclusterFile = 'var/fdb.cluster'"
        )
        .is_err()
    );
}

#[test]
fn test_invalid_values() {
    assert!(Config::load(&config("", "")).is_err());
    for id in ["0", "-1", "'42'"] {
        assert!(Config::load(&config(&format!("cluster_id = {id}"), "")).is_err());
    }
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\nclusterFile = ''"
        )
        .is_err()
    );
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = 'invalid'\n[fdb]\nclusterFile = 'var/fdb.cluster'"
        )
        .is_err()
    );
    assert!(Config::load("listen:\n  client: 127.0.0.1:12379").is_err());
}
