use kubefoundation_core::Config;

fn config(identity: &str, extra: &str) -> String {
    format!(
        "{identity}\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\n{extra}"
    )
}

#[test]
fn test_config_load() {
    let cfg = Config::load(&config("cluster_id = 42", "")).unwrap();
    assert_eq!(cfg.cluster_id, 42);
    assert_eq!(cfg.listen_client.to_string(), "127.0.0.1:12379");
    assert_eq!(cfg.listen_admin, None);
    assert_eq!(cfg.fdb.cluster_file, "var/fdb.cluster");
    assert_eq!(cfg.fdb.max_attempts, 6);
    assert_eq!(cfg.election.lease_ms, 15_000);
    assert_eq!(cfg.election.renew_interval_ms, 3000);
    assert_eq!(cfg.election.self_fence_ms, 12_000);
    assert_eq!(cfg.election.step_down_timeout_ms, 1000);
    assert_eq!(cfg.mvcc.scan_batch, 1000);
    assert_eq!(cfg.mvcc.scan_concurrency, 256);
    assert_eq!(cfg.mvcc.compact_batch, 256);
    assert_eq!(cfg.mvcc.commit_cache_entries, 500_000);
    assert_eq!(cfg.mvcc.value_cache_bytes, 1024 * 1024 * 1024);
    assert_eq!(cfg.compactor.interval_ms, 300_000);
    assert_eq!(cfg.compactor.concurrency, 2);
    assert_eq!(cfg.compactor.max_batches_per_sec, 20);
    assert_eq!(cfg.lease.revoke_batch, 1000);
    assert_eq!(cfg.lease.revoke_page_bytes, 1024 * 1024);
    assert_eq!(cfg.lease.scan_interval_ms, 60_000);
    assert_eq!(cfg.watch.broadcast_capacity, 64);
    assert_eq!(cfg.watch.page_bytes, 1024 * 1024);
    assert_eq!(cfg.watch.bucket_page, 16);
    assert_eq!(cfg.watch.sync_bucket_page, 128);
    assert_eq!(cfg.watch.metrics_interval_ms, 1000);
    assert_eq!(cfg.watch.progress_interval_ms, 10_000);
    assert_eq!(cfg.watch.event_queue, 1024);
    assert_eq!(cfg.watch.publish_buffer_bytes, 128 * 1024 * 1024);
    assert_eq!(cfg.watch.recent_bytes, 32 * 1024 * 1024);
    assert_eq!(cfg.watch.recent_max_pages, 256);
    assert_eq!(cfg.watch.publish_batch_ms, 0);
    assert_eq!(cfg.watch.publish_stall_ms, 1000);
    assert_eq!(cfg.server.loss_drain_timeout_ms, 250);
    assert_eq!(cfg.server.graceful_drain_timeout_ms, 5000);

    let custom = Config::load(
        "cluster_id = 42\n\
         [listen]\nclient = '127.0.0.1:12379'\nadmin = '127.0.0.1:12380'\n\
         [fdb]\ncluster_file = 'var/fdb.cluster'\nmax_attempts = 10\n\
         [election]\nlease_ms = 9000\nrenew_interval_ms = 2000\nself_fence_ms = 7000\nstep_down_timeout_ms = 2000\n\
         [mvcc]\nscan_batch = 512\nscan_concurrency = 16\ncompact_batch = 128\ncommit_cache_entries = 0\nvalue_cache_bytes = 65536\n\
         [compactor]\ninterval_ms = 60000\nconcurrency = 16\nmax_batches_per_sec = 50\n\
         [lease]\nrevoke_batch = 500\nrevoke_page_bytes = 524288\nscan_interval_ms = 30000\n\
         [watch]\nbroadcast_capacity = 128\npage_bytes = 262144\nbucket_page = 32\nsync_bucket_page = 64\nmetrics_interval_ms = 50\nprogress_interval_ms = 5000\nevent_queue = 512\npublish_buffer_bytes = 33554432\nrecent_bytes = 16777216\nrecent_max_pages = 128\npublish_batch_ms = 5\npublish_stall_ms = 80\n\
         [server]\nloss_drain_timeout_ms = 500\ngraceful_drain_timeout_ms = 10000",
    )
    .unwrap();
    assert_eq!(custom.listen_admin.unwrap().to_string(), "127.0.0.1:12380");
    assert_eq!(custom.fdb.max_attempts, 10);
    assert_eq!(custom.election.lease_ms, 9000);
    assert_eq!(custom.election.renew_interval_ms, 2000);
    assert_eq!(custom.election.self_fence_ms, 7000);
    assert_eq!(custom.election.step_down_timeout_ms, 2000);
    assert_eq!(custom.mvcc.scan_batch, 512);
    assert_eq!(custom.mvcc.scan_concurrency, 16);
    assert_eq!(custom.mvcc.compact_batch, 128);
    assert_eq!(custom.mvcc.commit_cache_entries, 0);
    assert_eq!(custom.mvcc.value_cache_bytes, 65_536);
    assert_eq!(custom.compactor.interval_ms, 60_000);
    assert_eq!(custom.compactor.concurrency, 16);
    assert_eq!(custom.compactor.max_batches_per_sec, 50);
    assert_eq!(custom.lease.revoke_batch, 500);
    assert_eq!(custom.lease.revoke_page_bytes, 524_288);
    assert_eq!(custom.lease.scan_interval_ms, 30_000);
    assert_eq!(custom.watch.broadcast_capacity, 128);
    assert_eq!(custom.watch.page_bytes, 262_144);
    assert_eq!(custom.watch.bucket_page, 32);
    assert_eq!(custom.watch.sync_bucket_page, 64);
    assert_eq!(custom.watch.metrics_interval_ms, 50);
    assert_eq!(custom.watch.progress_interval_ms, 5000);
    assert_eq!(custom.watch.event_queue, 512);
    assert_eq!(custom.watch.publish_buffer_bytes, 33_554_432);
    assert_eq!(custom.watch.recent_bytes, 16_777_216);
    assert_eq!(custom.watch.recent_max_pages, 128);
    assert_eq!(custom.watch.publish_batch_ms, 5);
    assert_eq!(custom.watch.publish_stall_ms, 80);
    assert_eq!(custom.server.loss_drain_timeout_ms, 500);
    assert_eq!(custom.server.graceful_drain_timeout_ms, 10_000);

    let bundled = Config::load(include_str!(
        "../../../kubefoundation/config/kubefoundation.toml"
    ))
    .unwrap();
    assert_eq!(bundled.cluster_id, 1);
}

#[test]
fn test_unknown_key() {
    assert!(Config::load(&config("cluster_id = 42\nextra = 1", "")).is_err());
    assert!(Config::load(&config("cluster_id = 42", "extra = 1")).is_err());
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[election]\nlease_ms = 6000\nextra = 1"
        ))
        .is_err()
    );
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[mvcc]\nscan_batch = 256\nextra = 1"
        ))
        .is_err()
    );
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[compactor]\ninterval_ms = 1000\nextra = 1"
        ))
        .is_err()
    );
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[lease]\nrevoke_batch = 256\nextra = 1"
        ))
        .is_err()
    );
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[receipt]\ngc_interval_ms = 500"
        ))
        .is_err()
    );
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[watch]\nbroadcast_capacity = 64\nextra = 1"
        ))
        .is_err()
    );
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[server]\nloss_drain_timeout_ms = 250\nextra = 1"
        ))
        .is_err()
    );
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = '127.0.0.1:1'\nextra = '127.0.0.1:2'\n[fdb]\ncluster_file = 'var/fdb.cluster'"
        )
        .is_err()
    );
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\nclusterFile = 'var/fdb.cluster'"
        )
        .is_err()
    );
    assert!(Config::load(&config("cluster_id = 42", "[watch]\noutput_queue = 1024")).is_err());
    assert!(
        Config::load(&config(
            "cluster_id = 42",
            "[watch]\nprev_kv_cache_bytes = 1024"
        ))
        .is_err()
    );
}

#[test]
fn test_invalid_values() {
    assert!(Config::load(&config("", "")).is_err());
    for id in ["0", "-1", "'42'"] {
        assert!(Config::load(&config(&format!("cluster_id = {id}"), "")).is_err());
    }
    for bad in [
        "[election]\nrenew_interval_ms = 0",
        "[election]\nlease_ms = 6000\nrenew_interval_ms = 1500\nself_fence_ms = 1500",
        "[election]\nlease_ms = 6000\nrenew_interval_ms = 1500\nself_fence_ms = 6000",
        "[election]\nlease_ms = 4000\nrenew_interval_ms = 1500\nself_fence_ms = 3500",
        "[election]\nstep_down_timeout_ms = 0",
        "[mvcc]\nscan_batch = 0",
        "[mvcc]\nscan_concurrency = 0",
        "[mvcc]\ncompact_batch = 0",
        "[compactor]\ninterval_ms = 0",
        "[compactor]\nconcurrency = 0",
        "[compactor]\nmax_batches_per_sec = 0",
        "[lease]\nrevoke_batch = 0",
        "[lease]\nrevoke_page_bytes = 0",
        "[lease]\nscan_interval_ms = 0",
        "[watch]\nbroadcast_capacity = 0",
        "[watch]\npage_bytes = 0",
        "[watch]\nbucket_page = 0",
        "[watch]\nsync_bucket_page = 0",
        "[watch]\nmetrics_interval_ms = 0",
        "[watch]\nprogress_interval_ms = 0",
        "[watch]\nevent_queue = 0",
        "[watch]\npublish_buffer_bytes = 0",
        "[watch]\npage_bytes = 2048\npublish_buffer_bytes = 1024",
        "[watch]\npublish_stall_ms = 0",
        "[server]\nloss_drain_timeout_ms = 0",
        "[server]\ngraceful_drain_timeout_ms = 0",
    ] {
        assert!(Config::load(&config("cluster_id = 42", bad)).is_err());
    }
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'\nmax_attempts = 0"
        )
        .is_err()
    );
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\nadmin = '127.0.0.1:12379'\n[fdb]\ncluster_file = 'var/fdb.cluster'"
        )
        .is_err()
    );
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = '127.0.0.1:12379'\n[fdb]\ncluster_file = ''"
        )
        .is_err()
    );
    assert!(
        Config::load(
            "cluster_id = 42\n[listen]\nclient = 'invalid'\n[fdb]\ncluster_file = 'var/fdb.cluster'"
        )
        .is_err()
    );
    let parse_err = Config::load("listen:\n  client: 127.0.0.1:12379").unwrap_err();
    assert!(matches!(parse_err, kubefoundation_core::Error::Config(_)));
    let valid_err = Config::load(&config("cluster_id = 0", "")).unwrap_err();
    assert!(matches!(valid_err, kubefoundation_core::Error::Invalid(_)));
}

#[tokio::test]
async fn test_cluster_session_open_validates_config() {
    let mut cfg = Config::load(&config("cluster_id = 42", "")).unwrap();
    cfg.cluster_id = 0;
    let err = kubefoundation_core::ClusterSession::open(&cfg)
        .await
        .err()
        .expect("invalid config must fail before fdb start");
    assert!(matches!(err, kubefoundation_core::Error::Invalid(_)));
}
