// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::time::Instant;

use super::{run_at, start};
use crate::Error;
use crate::config::FdbConfig;

#[test]
fn test_start_single_thread_options() {
    let missing_lib = FdbConfig {
        cluster_file: "var/fdb.cluster".into(),
        client_threads: 1,
        external_client_library: Some("/nonexistent/libfdb_c.so".into()),
        ..FdbConfig::default()
    };
    assert!(matches!(start(&missing_lib), Err(Error::Config(_))));

    let missing_tmp = FdbConfig {
        cluster_file: "var/fdb.cluster".into(),
        client_threads: 1,
        client_tmp_dir: Some("/nonexistent/fdb-tmp".into()),
        ..FdbConfig::default()
    };
    assert!(matches!(start(&missing_tmp), Err(Error::Config(_))));
}

#[tokio::test(start_paused = true)]
async fn test_run_at_deadline_error_fidelity() {
    let start = Instant::now();
    let deadline = start + Duration::from_secs(5);

    let ok_before = run_at(deadline, async {
        tokio::time::advance(Duration::from_secs(4)).await;
        Ok::<_, Error>(7u32)
    })
    .await;
    assert_eq!(ok_before.unwrap(), 7);

    let deadline2 = Instant::now() + Duration::from_secs(5);
    let err_at_deadline = run_at(deadline2, async {
        tokio::time::advance(Duration::from_secs(5)).await;
        Err::<u32, Error>(Error::LeadershipLost)
    })
    .await;
    assert!(matches!(err_at_deadline, Err(Error::LeadershipLost)));

    let deadline3 = Instant::now() + Duration::from_secs(5);
    let data_loss_past = run_at(deadline3, async {
        tokio::time::advance(Duration::from_secs(6)).await;
        Err::<u32, Error>(Error::data_loss("corrupt", b"k"))
    })
    .await;
    assert!(matches!(data_loss_past, Err(Error::DataLoss(_))));

    let deadline4 = Instant::now() + Duration::from_secs(5);
    let ok_at_deadline = run_at(deadline4, async {
        tokio::time::advance(Duration::from_secs(5)).await;
        Ok::<_, Error>(9u32)
    })
    .await;
    assert!(matches!(ok_at_deadline, Err(Error::Timeout)));

    let deadline5 = Instant::now() + Duration::from_secs(5);
    let hung = run_at(deadline5, std::future::pending::<Result<u32, Error>>()).await;
    assert!(matches!(hung, Err(Error::Timeout)));
}
