// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, advance};

use super::classify_renew;
use crate::Error;
use crate::election::{LeaderFence, Leadership};

fn leadership() -> Leadership {
    Leadership {
        fence: Arc::new(LeaderFence::new(1, [7; 16])),
        lease_anchor: Instant::now(),
    }
}

#[tokio::test(start_paused = true)]
async fn test_renew_lease_anchor() {
    let current = leadership();
    let anchor = current.lease_anchor;
    let timeout = Duration::from_millis(100);
    advance(Duration::from_millis(60)).await;
    let attempt = Instant::now();
    advance(Duration::from_millis(30)).await;
    let (remaining, error) =
        classify_renew(Err(Error::Timeout), attempt, anchor, timeout, &current)
            .unwrap()
            .unwrap();
    assert!(matches!(error, Error::Timeout));
    assert_eq!(remaining, Duration::from_millis(10));
    assert!(!current.fence.is_lost());

    advance(remaining).await;
    assert!(
        classify_renew(Ok(()), attempt, anchor, timeout, &current)
            .unwrap()
            .is_none()
    );
    assert!(!current.fence.is_lost());
    assert!(matches!(
        classify_renew(Err(Error::Timeout), attempt, anchor, timeout, &current),
        Err(Error::LeadershipLost)
    ));
    assert!(current.fence.is_lost());
}

#[tokio::test(start_paused = true)]
async fn test_renew_terminal_errors() {
    let timeout = Duration::from_secs(1);
    let current = leadership();
    let anchor = current.lease_anchor;
    advance(timeout).await;
    assert!(matches!(
        classify_renew(Ok(()), anchor, anchor, timeout, &current),
        Err(Error::LeadershipLost)
    ));
    assert!(current.fence.is_lost());

    let current = leadership();
    let anchor = current.lease_anchor;
    assert!(matches!(
        classify_renew(
            Err(Error::Internal("renew".into())),
            anchor,
            anchor,
            timeout,
            &current
        ),
        Err(Error::Internal(_))
    ));
    assert!(current.fence.is_lost());
}
