// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use tokio::time::Instant;

use super::{run_at, start};
use crate::Error;
use crate::config::FdbConfig;

#[test]
fn test_start_single_thread_options() {
    let missing = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml/missing");
    for (field, library, tmp_dir) in [
        ("external_client_library", Some(missing.into()), None),
        ("client_tmp_dir", None, Some(missing.into())),
    ] {
        let config = FdbConfig {
            client_threads: 1,
            external_client_library: library,
            client_tmp_dir: tmp_dir,
            ..FdbConfig::default()
        };

        let result = start(&config);

        assert!(
            matches!(result, Err(Error::Config(msg)) if msg.contains(field) && msg.contains(missing)),
            "{field}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn test_run_at_success_deadline() {
    for (elapsed, expected) in [(4, Some(7)), (5, None), (6, None)] {
        let deadline = Instant::now() + Duration::from_secs(5);

        let result = run_at(deadline, async {
            tokio::time::advance(Duration::from_secs(elapsed)).await;
            Ok(7)
        })
        .await;

        match expected {
            Some(value) => assert_eq!(result.unwrap(), value),
            None => assert!(matches!(result, Err(Error::Timeout)), "{elapsed}s"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn test_run_at_deadline_error_fidelity() {
    let deadline = Instant::now() + Duration::from_secs(5);

    let result = run_at(deadline, async {
        tokio::time::advance(Duration::from_secs(5)).await;
        Err::<(), _>(Error::LeadershipLost)
    })
    .await;

    assert!(matches!(result, Err(Error::LeadershipLost)));
}

#[tokio::test(start_paused = true)]
async fn test_run_at_late_data_loss() {
    let deadline = Instant::now() + Duration::from_secs(5);

    let result = run_at(deadline, async {
        tokio::time::advance(Duration::from_secs(6)).await;
        Err::<(), _>(Error::data_loss("corrupt", b"k"))
    })
    .await;

    assert!(matches!(result, Err(Error::DataLoss(_))));
}

#[tokio::test(start_paused = true)]
async fn test_run_at_pending_timeout() {
    let deadline = Instant::now() + Duration::from_secs(5);

    let result = run_at(deadline, std::future::pending::<Result<(), Error>>()).await;

    assert!(matches!(result, Err(Error::Timeout)));
    assert_eq!(Instant::now(), deadline);
}
