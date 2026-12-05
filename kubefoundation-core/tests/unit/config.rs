use kubefoundation_core::{ClusterSession, Config, Error};

fn config(identity: &str, extra: &str) -> String {
    format!(
        "{identity}\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\n{extra}"
    )
}

#[test]
fn test_config_load() {
    let minimal = Config::load(&config("cluster_id = 42", "")).unwrap();
    assert_eq!(minimal.cluster_id, 42);
    assert_eq!(minimal.listen_admin, None);

    let custom = Config::load(
        "cluster_id = 7\n\
         [listen]\nclient = '127.0.0.1:12379'\nadmin = '127.0.0.1:12380'\n\
         [fdb]\ncluster_file = 'var/fdb.cluster'\nclient_threads = 2\nexternal_client_library = '/usr/lib/libfdb_c.so'\nclient_tmp_dir = '/tmp'\n\
         [mvcc]\ncommit_cache_entries = 0\nvalue_cache_bytes = 0\n\
         [watch]\nrecent_bytes = 0\n\
         [server]\nmax_request_bytes = 2097152",
    )
    .unwrap();
    assert_eq!(custom.listen_admin.unwrap().to_string(), "127.0.0.1:12380");
    assert_eq!(custom.fdb.client_threads, 2);
    assert_eq!(
        custom.fdb.external_client_library.as_deref(),
        Some("/usr/lib/libfdb_c.so")
    );
    assert_eq!(custom.fdb.client_tmp_dir.as_deref(), Some("/tmp"));
    assert_eq!(custom.mvcc.commit_cache_entries, 0);
    assert_eq!(custom.mvcc.value_cache_bytes, 0);
    assert_eq!(custom.watch.recent_bytes, 0);
    assert_eq!(custom.server.max_request_bytes, 2_097_152);

    let bundled = Config::load(include_str!(
        "../../../kubefoundation/config/kubefoundation.toml"
    ))
    .unwrap();
    assert!(bundled.cluster_id > 0);
}

#[test]
fn test_config_unknown_key() {
    let cases = [
        config("cluster_id = 42\nextra = 1", ""),
        config("cluster_id = 42", "[unknown]\nfoo = 1"),
        config("cluster_id = 42", "[election]\nextra = 1"),
        config("cluster_id = 42", "[mvcc]\nextra = 1"),
        config("cluster_id = 42", "[compactor]\nextra = 1"),
        config("cluster_id = 42", "[lease]\nextra = 1"),
        config("cluster_id = 42", "[watch]\nextra = 1"),
        config("cluster_id = 42", "[server]\nextra = 1"),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\nextra = '127.0.0.1:12380'\n[fdb]\ncluster_file = 'var/fdb.cluster'".to_string(),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\nextra = 1".to_string(),
    ];
    for text in cases {
        assert!(matches!(Config::load(&text), Err(Error::Config(_))));
    }
}

#[test]
fn test_config_invalid() {
    for bad_syntax in [
        config("", ""),
        config("cluster_id = -1", ""),
        config("cluster_id = '42'", ""),
        "cluster_id = 42\n[listen]\nclient = 'invalid'\n[fdb]\ncluster_file = 'var/fdb.cluster'"
            .to_string(),
        "listen:\n  client: 127.0.0.1:12379".to_string(),
    ] {
        assert!(matches!(Config::load(&bad_syntax), Err(Error::Config(_))));
    }

    let invalid_semantics = [
        config("cluster_id = 0", ""),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\nadmin = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'".to_string(),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = '   '".to_string(),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\nmax_attempts = 0".to_string(),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\nclient_threads = 0".to_string(),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\nclient_threads = 1025".to_string(),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\nexternal_client_library = '  '".to_string(),
        "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\nclient_tmp_dir = ''".to_string(),
        config("cluster_id = 42", "[election]\nrenew_interval_ms = 0"),
        config("cluster_id = 42", "[election]\nlease_ms = 6000\nrenew_interval_ms = 1500\nself_fence_ms = 1500"),
        config("cluster_id = 42", "[election]\nlease_ms = 6000\nrenew_interval_ms = 1500\nself_fence_ms = 6000"),
        config("cluster_id = 42", "[election]\nlease_ms = 4000\nrenew_interval_ms = 1500\nself_fence_ms = 3500"),
        config("cluster_id = 42", "[mvcc]\nscan_batch = 0"),
        config("cluster_id = 42", "[watch]\npage_bytes = 2048\npublish_buffer_bytes = 1024"),
        config("cluster_id = 42", "[server]\ngraceful_drain_timeout_ms = 0"),
        config("cluster_id = 42", "[server]\nmax_request_bytes = 32768"),
        config("cluster_id = 42", "[server]\nmax_request_bytes = 8388608"),
    ];
    for text in invalid_semantics {
        assert!(matches!(Config::load(&text), Err(Error::Invalid(_))));
    }
}

#[tokio::test]
async fn test_cluster_session_open_invalid_config() {
    let mut cfg = Config::load(&config("cluster_id = 42", "")).unwrap();
    cfg.cluster_id = 0;
    let err = ClusterSession::open(&cfg)
        .await
        .err()
        .expect("invalid config must fail before fdb start");
    assert!(matches!(err, Error::Invalid(_)));
}
