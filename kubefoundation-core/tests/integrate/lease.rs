use std::sync::Arc;
use std::time::Duration;

use kubefoundation_proto::etcdserverpb::LeaseGrantRequest;
use kubefoundation_proto::etcdserverpb::lease_server::Lease;
use tokio::join;
use tonic::{Code, Request};

use super::*;
use crate::command::{CasTxn, RangeQuery};
use crate::config::LeaseConfig;
use crate::error::NOT_COMMITTED;
use crate::fdb::{RangeOption, StreamingMode, WriteStep};
use crate::layout::{ChangeRecord, OP_DELETE, OP_PUT};
use crate::lessor::{Lessor, run_reaper};
use crate::metrics::TxOp;
use crate::mvcc::{ExpiredLease, RevokeStep};
use crate::rev::CommitVersion;
use crate::service::HeaderCtx;
use crate::util::{continue_key, now_ms};
use crate::{Error, LeaseService};

#[tokio::test]
async fn test_lease_grant() {
    let cluster_id = random_cluster();
    let store = Arc::new(shared_store(cluster_id).await);
    let lessor = new_lessor(Arc::clone(&store));
    let epoch = store.fence.epoch();
    let service = LeaseService::new(Arc::clone(&lessor), HeaderCtx::new(cluster_id, epoch));
    let response = service
        .lease_grant(Request::new(LeaseGrantRequest { ttl: -1, id: 0 }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.ttl, 5);
    assert!(response.id > 0);
    let header = response.header.unwrap();
    assert_eq!(header.revision, response.id);
    assert_eq!(header.cluster_id, cluster_id);
    assert_eq!(header.member_id, epoch);
    let record = lease_record(&store, response.id).await.unwrap();
    assert_eq!(record.ttl_secs, 5);
    assert!(!record.revoking);
    assert_eq!(
        store.find_expired_leases(now_ms(), 16).await.unwrap(),
        crate::mvcc::ExpiredLeases::NextExpiry(Some(record.expire_at_ms))
    );
    assert_eq!(
        store
            .find_expired_leases(record.expire_at_ms, 16)
            .await
            .unwrap(),
        crate::mvcc::ExpiredLeases::Expired(vec![ExpiredLease::for_test(
            response.id,
            record.expire_at_ms,
        )])
    );
    assert_eq!(store.range(pods_query(true, 1)).await.unwrap().count, 0);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    assert!(
        tx.get_range(
            &RangeOption::from(store.cluster.layout.change_range()),
            1,
            true
        )
        .await
        .unwrap()
        .is_empty()
    );
    for (ttl, id, code) in [
        (5, 1, Code::Unimplemented),
        (9_000_000_001, 0, Code::OutOfRange),
        (i64::MAX, 0, Code::OutOfRange),
    ] {
        assert_eq!(
            service
                .lease_grant(Request::new(LeaseGrantRequest { ttl, id }))
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    let (a, b) = join!(lessor.grant(30), lessor.grant(30));
    let (a, b) = (a.unwrap().0, b.unwrap().0);
    assert_ne!(a, b);
    assert!(lease_record(&store, a).await.is_some());
    assert!(lease_record(&store, b).await.is_some());
    assert_eq!(lessor.grant(9_000_000_000).await.unwrap().1, 9_000_000_000);
}

#[tokio::test]
async fn test_lease_attachment() {
    let store = Arc::new(new_store().await);
    let lessor = new_lessor(Arc::clone(&store));
    let a = lessor.grant(60).await.unwrap().0;
    let b = lessor.grant(60).await.unwrap().0;
    let key = b"/registry/pods/leased";
    let original = lease_record(&store, a).await.unwrap();
    let first = store.cas_txn(leased_put(key, b"v1", 0, a)).await.unwrap();
    assert!(attachment_exists(&store, a, key).await);
    let second = store
        .cas_txn(leased_put(key, b"v2", first.revision, a))
        .await
        .unwrap();
    assert_eq!(lease_record(&store, a).await.unwrap(), original);
    let mismatch_bad_lease = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..leased_put(key, b"never", 0, -1)
        })
        .await
        .unwrap();
    assert!(!mismatch_bad_lease.succeeded);
    assert_eq!(mismatch_bad_lease.kv.unwrap().lease, a);
    assert!(matches!(
        store
            .cas_txn(leased_put(key, b"never", second.revision, -1))
            .await,
        Err(Error::LeaseNotFound)
    ));
    let failed = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..put_txn(key, b"never", 0)
        })
        .await
        .unwrap();
    assert!(!failed.succeeded);
    assert_eq!(failed.kv.unwrap().lease, a);
    let third = store
        .cas_txn(leased_put(key, b"v3", second.revision, b))
        .await
        .unwrap();
    assert!(!attachment_exists(&store, a, key).await);
    assert!(attachment_exists(&store, b, key).await);
    let current = store.range(point_query(key)).await.unwrap();
    assert_eq!(current.kvs[0].lease, b);
    let historical = store
        .range(RangeQuery {
            revision: first.revision,
            keys_only: true,
            ..point_query(key)
        })
        .await
        .unwrap();
    assert_eq!(historical.kvs[0].lease, a);
    assert!(historical.kvs[0].value.is_empty());
    let detached = store
        .cas_txn(leased_put(key, b"v4", third.revision, 0))
        .await
        .unwrap();
    assert!(!attachment_exists(&store, b, key).await);
    assert_eq!(store.range(point_query(key)).await.unwrap().kvs[0].lease, 0);
    for id in [-1, 1] {
        assert!(matches!(
            store
                .cas_txn(leased_put(key, b"bad", detached.revision, id))
                .await,
            Err(Error::LeaseNotFound)
        ));
    }
    let attached = store
        .cas_txn(leased_put(key, b"v5", detached.revision, a))
        .await
        .unwrap();
    store
        .cas_txn(delete_txn(key, attached.revision))
        .await
        .unwrap();
    assert!(!attachment_exists(&store, a, key).await);
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 0);
}

#[tokio::test]
async fn test_lease_expiry_conflicts() {
    let store = Arc::new(new_store().await);
    let lessor = new_lessor(Arc::clone(&store));
    let id = lessor.grant(5).await.unwrap().0;
    let replacement = lessor.grant(60).await.unwrap().0;
    let a = b"/registry/pods/a";
    let b = b"/registry/pods/b";
    let c = b"/registry/pods/c";
    let ra = store.cas_txn(leased_put(a, b"old-a", 0, id)).await.unwrap();
    let rb = store.cas_txn(leased_put(b, b"old-b", 0, id)).await.unwrap();
    let rc = store.cas_txn(leased_put(c, b"old-c", 0, id)).await.unwrap();

    let ra2 = store
        .cas_txn(leased_put(a, b"new-a", ra.revision, replacement))
        .await
        .unwrap();
    store.cas_txn(delete_txn(b, rb.revision)).await.unwrap();
    store.cas_txn(put_txn(b, b"reborn", 0)).await.unwrap();

    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let reaper = tokio::spawn(run_reaper(Arc::clone(&lessor), stop_rx));
    tokio::time::timeout(Duration::from_secs(10), async {
        while lease_record(&store, id).await.is_some() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    drop(_stop_tx);
    reaper.await.unwrap().unwrap();

    let stale = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..leased_put(a, b"late", ra.revision, id)
        })
        .await
        .unwrap();
    assert!(!stale.succeeded);
    assert_eq!(stale.kv.unwrap().lease, replacement);
    assert!(matches!(
        store
            .cas_txn(leased_put(a, b"late", ra2.revision, id))
            .await,
        Err(Error::LeaseNotFound)
    ));
    assert_eq!(
        store.range(point_query(a)).await.unwrap().kvs[0].lease,
        replacement
    );
    assert_eq!(
        store.range(point_query(b)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        b"reborn"
    );
    assert_eq!(store.range(point_query(c)).await.unwrap().count, 0);
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 2);
    let history = store
        .range(RangeQuery {
            revision: rc.revision,
            ..point_query(c)
        })
        .await
        .unwrap();
    assert_eq!(history.kvs[0].lease, id);
    assert_eq!(history.kvs[0].value.as_ref(), b"old-c");
}

#[tokio::test]
async fn test_lessor_shared_lease() {
    use futures::{StreamExt, TryStreamExt, stream};

    let cluster_id = random_cluster();
    let store = Arc::new(shared_store(cluster_id).await);
    let expire = now_ms() + 5000;
    let id = store.put_lease(5, expire).await.unwrap();
    let record = lease_record(&store, id).await.unwrap();
    stream::iter(0..1000)
        .map(|index| {
            let store = &store;
            async move {
                let key = format!("/registry/pods/shared-{index:04}");
                store.cas_txn(leased_put(key.as_bytes(), b"v", 0, id)).await
            }
        })
        .buffered(8)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let empty = store.put_lease(5, now_ms() + 5000).await.unwrap();
    let small = store.put_lease(5, now_ms() + 5000).await.unwrap();
    store
        .cas_txn(leased_put(b"/registry/pods/small", b"v", 0, small))
        .await
        .unwrap();
    await_expiry(record).await;
    step_down_store(&store).await.unwrap();
    let started = std::time::Instant::now();
    let backend = bootstrap_backend(fdb(), cluster_id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while lease_record(&store, id).await.is_some()
            || lease_record(&store, empty).await.is_some()
            || lease_record(&store, small).await.is_some()
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    eprintln!("1000-key shared lease reclaimed in {:?}", started.elapsed());
    assert_eq!(store.range(pods_query(true, 1)).await.unwrap().count, 0);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    assert!(
        tx.get_range(
            &RangeOption::from(store.cluster.layout.lease_record_range()),
            1,
            true
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert!(
        tx.get_range(
            &RangeOption::from(store.cluster.layout.lease_expiry_range()),
            1,
            true
        )
        .await
        .unwrap()
        .is_empty()
    );
    let (mut begin, end) = store.cluster.layout.change_range();
    let mut puts = std::collections::BTreeMap::new();
    let mut deletes = std::collections::BTreeMap::new();
    loop {
        let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
        let rows = tx
            .get_range(
                &RangeOption {
                    limit: Some(256),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await
            .unwrap();
        for row in rows.iter() {
            let (change, _): (ChangeRecord, _) = bincode::serde::decode_from_slice(
                row.value(),
                bincode::config::standard().with_fixed_int_encoding(),
            )
            .unwrap();
            if change.op == OP_PUT {
                assert!(puts.insert(change.key, ()).is_none());
            } else {
                assert_eq!(change.op, OP_DELETE);
                assert!(deletes.insert(change.key, change.prev_commit).is_none());
            }
        }
        if !rows.more() {
            break;
        }
        begin = continue_key(rows.last().unwrap().key()).to_vec();
    }
    assert_eq!(puts.len(), 1001);
    assert_eq!(deletes.len(), 1001);
    for (key, previous) in deletes {
        assert!(puts.contains_key(&key));
        let value = store
            .range(RangeQuery {
                revision: store.cluster.codec.to_revision(previous),
                ..point_query(&key)
            })
            .await
            .unwrap();
        assert_eq!(value.kvs[0].value.as_ref(), b"v");
        assert!(value.kvs[0].lease == id || value.kvs[0].lease == small);
    }
    backend.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_lease_mark_revoking_conflict() {
    let store = Arc::new(new_store().await);
    let lessor = new_lessor(Arc::clone(&store));
    let (id, _) = lessor.grant(60).await.unwrap();
    let existing = b"/registry/pods/existing";
    let early_key = b"/registry/pods/a-inflight-early";
    let late_key = b"/registry/pods/inflight-late";
    let after_delete_key = b"/registry/pods/inflight-after-delete";
    store
        .cas_txn(leased_put(existing, b"v1", 0, id))
        .await
        .unwrap();

    let early_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut early_mtxn = store.new_txn(&early_tx);
    assert!(matches!(
        store
            .prepare_cas(&mut early_mtxn, &leased_put(early_key, b"early", 0, id))
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));

    let late_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut late_mtxn = store.new_txn(&late_tx);
    assert!(matches!(
        store
            .prepare_cas(&mut late_mtxn, &leased_put(late_key, b"late", 0, id))
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));

    let after_delete_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut after_delete_mtxn = store.new_txn(&after_delete_tx);
    assert!(matches!(
        store
            .prepare_cas(
                &mut after_delete_mtxn,
                &leased_put(after_delete_key, b"after-delete", 0, id),
            )
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));

    early_tx.commit().await.unwrap();
    assert_eq!(store.range(point_query(early_key)).await.unwrap().count, 1);
    assert!(attachment_exists(&store, id, early_key).await);

    let page_bytes = LeaseConfig::default().revoke_page_bytes;
    let expiry_ms = lease_record(&store, id).await.unwrap().expire_at_ms;
    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 1, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Continue
    );
    assert!(lease_record(&store, id).await.unwrap().revoking);

    assert_eq!(late_tx.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(store.range(point_query(late_key)).await.unwrap().count, 0);
    assert!(!attachment_exists(&store, id, late_key).await);

    assert!(matches!(
        store
            .cas_txn(leased_put(late_key, b"after-mark", 0, id))
            .await,
        Err(Error::LeaseNotFound)
    ));

    let mismatch = store
        .cas_txn(CasTxn {
            get_on_failure: true,
            ..leased_put(existing, b"stale", 0, id)
        })
        .await
        .unwrap();
    assert!(!mismatch.succeeded);
    assert_eq!(mismatch.kv.unwrap().value.as_ref(), b"v1");

    while store
        .revoke_lease_step(&mut lease, 256, page_bytes)
        .await
        .unwrap()
        == RevokeStep::Continue
    {}
    assert_eq!(store.range(point_query(existing)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(early_key)).await.unwrap().count, 0);
    assert!(!attachment_exists(&store, id, existing).await);
    assert!(!attachment_exists(&store, id, early_key).await);

    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id).await.is_none());
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from(store.cluster.layout.lease_expiry_range()),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );

    assert_eq!(
        after_delete_tx.commit().await.unwrap_err().code(),
        NOT_COMMITTED
    );
    assert_eq!(
        store
            .range(point_query(after_delete_key))
            .await
            .unwrap()
            .count,
        0
    );
    assert!(!attachment_exists(&store, id, after_delete_key).await);
}

#[tokio::test]
async fn test_lease_recover_future_expiry() {
    let store = Arc::new(new_store().await);
    let expiry_ms = now_ms() + 60_000;
    let id = store.put_lease(60, expiry_ms).await.unwrap();
    let key = b"/registry/pods/recover-revoking-a";
    let key2 = b"/registry/pods/recover-revoking-b";
    store.cas_txn(leased_put(key, b"v", 0, id)).await.unwrap();
    store.cas_txn(leased_put(key2, b"v", 0, id)).await.unwrap();
    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 1, LeaseConfig::default().revoke_page_bytes)
            .await
            .unwrap(),
        RevokeStep::Continue
    );

    let lessor = Arc::new(Lessor::new(Arc::clone(&store), LeaseConfig::default()));
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let reaper = tokio::spawn(run_reaper(Arc::clone(&lessor), stop_rx));
    tokio::time::timeout(Duration::from_secs(5), async {
        while lease_record(&store, id).await.is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(store.range(point_query(key)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(key2)).await.unwrap().count, 0);
    assert!(!attachment_exists(&store, id, key).await);
    assert!(!attachment_exists(&store, id, key2).await);
    drop(_stop_tx);
    reaper.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_lessor_dangling_expiry() {
    use futures::{StreamExt, TryStreamExt, stream};

    let store = Arc::new(new_store().await);
    let lessor = Arc::new(Lessor::new(
        Arc::clone(&store),
        LeaseConfig {
            scan_interval_ms: 50,
            ..LeaseConfig::default()
        },
    ));
    let (active_id, _) = lessor.grant(60).await.unwrap();
    let active_expiry = lease_record(&store, active_id).await.unwrap().expire_at_ms;
    let (promoted_id, _) = lessor.grant(60).await.unwrap();
    let promoted_expiry = lease_record(&store, promoted_id)
        .await
        .unwrap()
        .expire_at_ms;
    let promoted_key = b"/registry/pods/promoted-revoking-a";
    let promoted_key2 = b"/registry/pods/promoted-revoking-b";
    store
        .cas_txn(leased_put(promoted_key, b"v", 0, promoted_id))
        .await
        .unwrap();
    store
        .cas_txn(leased_put(promoted_key2, b"v", 0, promoted_id))
        .await
        .unwrap();
    let mut promoted_lease = ExpiredLease::for_test(promoted_id, promoted_expiry);
    assert_eq!(
        store
            .revoke_lease_step(
                &mut promoted_lease,
                1,
                LeaseConfig::default().revoke_page_bytes,
            )
            .await
            .unwrap(),
        RevokeStep::Continue
    );

    let missed_id = store.put_lease(5, now_ms() - 10).await.unwrap();
    let missed_revoking_expiry = now_ms() + 60_000;
    let missed_revoking_id = store.put_lease(60, missed_revoking_expiry).await.unwrap();
    let missed_revoking_key = b"/registry/pods/missed-revoking-a";
    let missed_revoking_key2 = b"/registry/pods/missed-revoking-b";
    store
        .cas_txn(leased_put(missed_revoking_key, b"v", 0, missed_revoking_id))
        .await
        .unwrap();
    store
        .cas_txn(leased_put(
            missed_revoking_key2,
            b"v",
            0,
            missed_revoking_id,
        ))
        .await
        .unwrap();
    let mut missed_lease = ExpiredLease::for_test(missed_revoking_id, missed_revoking_expiry);
    assert_eq!(
        store
            .revoke_lease_step(
                &mut missed_lease,
                1,
                LeaseConfig::default().revoke_page_bytes,
            )
            .await
            .unwrap(),
        RevokeStep::Continue
    );

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let reaper = tokio::spawn(run_reaper(Arc::clone(&lessor), stop_rx));
    tokio::time::timeout(Duration::from_secs(5), async {
        while lease_record(&store, missed_id).await.is_some()
            || lease_record(&store, missed_revoking_id).await.is_some()
            || lease_record(&store, promoted_id).await.is_some()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        store
            .range(point_query(missed_revoking_key))
            .await
            .unwrap()
            .count,
        0
    );
    assert_eq!(
        store.range(point_query(promoted_key)).await.unwrap().count,
        0
    );

    let granted = stream::iter(0..20)
        .map(|_| lessor.grant(60))
        .buffer_unordered(4)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(granted.len(), 20);
    assert!(lease_record(&store, active_id).await.is_some());

    let mut mismatch_lease = ExpiredLease::for_test(active_id, active_expiry + 1);
    let mismatch_err = store
        .revoke_lease_step(
            &mut mismatch_lease,
            256,
            LeaseConfig::default().revoke_page_bytes,
        )
        .await
        .unwrap_err();
    assert!(matches!(mismatch_err, Error::DataLoss { .. }));
    assert_eq!(
        mismatch_lease,
        ExpiredLease::for_test(active_id, active_expiry + 1)
    );

    let active_commit = store.cluster.codec.versionstamp(active_id);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(&store.cluster.layout.pack_lease_record_key(active_commit));
    tx.commit().await.unwrap();
    let mut dangling_lease = ExpiredLease::for_test(active_id, active_expiry);
    let dangling_err = store
        .revoke_lease_step(
            &mut dangling_lease,
            256,
            LeaseConfig::default().revoke_page_bytes,
        )
        .await
        .unwrap_err();
    assert!(matches!(dangling_err, Error::DataLoss { .. }));

    let dangling_due_id = store.put_lease(5, now_ms() - 10).await.unwrap();
    let dangling_due_commit = store.cluster.codec.versionstamp(dangling_due_id);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    tx.clear(
        &store
            .cluster
            .layout
            .pack_lease_record_key(dangling_due_commit),
    );
    tx.commit().await.unwrap();

    let reaper_err = tokio::time::timeout(Duration::from_secs(5), reaper)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(reaper_err, Error::DataLoss { .. }));
    drop(stop_tx);
}

#[tokio::test]
async fn test_revoke_page_batch() {
    use futures::{StreamExt, TryStreamExt, stream};

    let store = Arc::new(new_store().await);
    let expiry_ms = now_ms() + 60_000;
    let id = store.put_lease(60, expiry_ms).await.unwrap();
    stream::iter(0..600)
        .map(|i| {
            let store = &store;
            async move {
                let key = format!("/registry/pods/batch-{i:04}");
                store.cas_txn(leased_put(key.as_bytes(), b"v", 0, id)).await
            }
        })
        .buffered(8)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    let mut steps = 0usize;
    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    loop {
        steps += 1;
        if store
            .revoke_lease_step(&mut lease, 256, LeaseConfig::default().revoke_page_bytes)
            .await
            .unwrap()
            == RevokeStep::Done
        {
            break;
        }
    }
    assert_eq!(steps, 3);
    assert_eq!(store.range(pods_query(true, 1)).await.unwrap().count, 0);
    assert!(lease_record(&store, id).await.is_none());

    let commit = store.cluster.codec.versionstamp(id);
    let attach_bounds = store.cluster.layout.lease_attachment_range(commit);
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from((attach_bounds.0.as_slice(), attach_bounds.1.as_slice())),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from(store.cluster.layout.lease_expiry_range()),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );

    let (mut begin, end) = store.cluster.layout.change_range();
    let mut groups: std::collections::BTreeMap<CommitVersion, Vec<u16>> =
        std::collections::BTreeMap::new();
    loop {
        let rows = store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption {
                    limit: Some(256),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await
            .unwrap();
        for row in rows.iter() {
            let (_, rev_commit, seq) = store.cluster.layout.unpack_change_key(row.key()).unwrap();
            let change = ChangeRecord::decode(row.value(), row.key()).unwrap();
            if change.op == OP_DELETE {
                groups.entry(rev_commit).or_default().push(seq);
            }
        }
        if !rows.more() {
            break;
        }
        begin = continue_key(rows.last().unwrap().key()).to_vec();
    }
    assert_eq!(groups.len(), 3);
    let mut total_deleted = 0usize;
    for mut seqs in groups.into_values() {
        seqs.sort_unstable();
        let expected: Vec<u16> = (0..seqs.len() as u16).collect();
        assert_eq!(seqs, expected);
        total_deleted += seqs.len();
    }
    assert_eq!(total_deleted, 600);
}

#[tokio::test]
async fn test_revoke_page_stale_attachments() {
    let store = new_store().await;
    let expiry_ms = now_ms() - 10;
    let id = store.put_lease(5, expiry_ms).await.unwrap();
    let replacement = store.put_lease(60, now_ms() + 60_000).await.unwrap();

    let k_live = b"/registry/pods/stale-live";
    let k_overwritten = b"/registry/pods/stale-overwritten";
    let k_deleted = b"/registry/pods/stale-deleted";
    let k_recreated = b"/registry/pods/stale-recreated";

    store
        .cas_txn(leased_put(k_live, b"live", 0, id))
        .await
        .unwrap();
    store
        .cas_txn(leased_put(k_overwritten, b"rep", 0, replacement))
        .await
        .unwrap();
    let del_rev = store
        .cas_txn(put_txn(k_deleted, b"gone", 0))
        .await
        .unwrap()
        .revision;
    store.cas_txn(delete_txn(k_deleted, del_rev)).await.unwrap();
    store
        .cas_txn(put_txn(k_recreated, b"free", 0))
        .await
        .unwrap();

    let commit = store.cluster.codec.versionstamp(id);
    let tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    for k in [
        k_overwritten.as_slice(),
        k_deleted.as_slice(),
        k_recreated.as_slice(),
    ] {
        tx.set(
            &store.cluster.layout.pack_lease_attachment_key(commit, k),
            &[],
        );
    }
    tx.commit().await.unwrap();

    let mut lease = ExpiredLease::for_test(id, expiry_ms);
    assert_eq!(
        store
            .revoke_lease_step(&mut lease, 256, LeaseConfig::default().revoke_page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id).await.is_none());

    assert_eq!(store.range(point_query(k_live)).await.unwrap().count, 0);
    assert_eq!(
        store.range(point_query(k_overwritten)).await.unwrap().kvs[0].lease,
        replacement
    );
    assert_eq!(
        store.range(point_query(k_recreated)).await.unwrap().kvs[0]
            .value
            .as_ref(),
        b"free"
    );
    let bounds = store.cluster.layout.lease_attachment_range(commit);
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from((bounds.0.as_slice(), bounds.1.as_slice())),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.range(pods_query(true, 0)).await.unwrap().count, 2);
}

#[tokio::test]
async fn test_lease_revoke_maybe_committed() {
    let store = Arc::new(new_store().await);
    let page_bytes = LeaseConfig::default().revoke_page_bytes;

    let expiry1 = now_ms() + 60_000;
    let id1 = store.put_lease(60, expiry1).await.unwrap();
    let k1 = b"/registry/pods/single-step-1";
    let k2 = b"/registry/pods/single-step-2";
    store.cas_txn(leased_put(k1, b"v1", 0, id1)).await.unwrap();
    store.cas_txn(leased_put(k2, b"v2", 0, id1)).await.unwrap();

    let mut handle1 = ExpiredLease::for_test(id1, expiry1);
    assert_eq!(
        store
            .revoke_lease_step(&mut handle1, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id1).await.is_none());
    assert_eq!(store.range(point_query(k1)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(k2)).await.unwrap().count, 0);
    assert!(
        store
            .cluster
            .db
            .tx(TxOp::TxnCas)
            .unwrap()
            .get_range(
                &RangeOption::from(store.cluster.layout.lease_expiry_range()),
                1,
                true,
            )
            .await
            .unwrap()
            .is_empty()
    );

    let mut replay_done = ExpiredLease::for_test(id1, expiry1);
    assert_eq!(
        store
            .revoke_lease_step(&mut replay_done, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );

    let expiry2 = now_ms() + 60_000;
    let id2 = store.put_lease(60, expiry2).await.unwrap();
    let ka = b"/registry/pods/maybe-a";
    let kb = b"/registry/pods/maybe-b";
    let kc = b"/registry/pods/maybe-c";
    store.cas_txn(leased_put(ka, b"va", 0, id2)).await.unwrap();
    store.cas_txn(leased_put(kb, b"vb", 0, id2)).await.unwrap();

    let tail_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    let mut tail_mtxn = store.new_txn(&tail_tx);
    assert!(matches!(
        store
            .prepare_cas(&mut tail_mtxn, &leased_put(kc, b"vc", 0, id2))
            .await
            .unwrap(),
        WriteStep::Commit(_)
    ));
    tail_tx.commit().await.unwrap();

    let mut first = ExpiredLease::for_test(id2, expiry2);
    assert_eq!(
        store
            .revoke_lease_step(&mut first, 1, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Continue
    );
    assert!(lease_record(&store, id2).await.unwrap().revoking);

    let mut replay_revoking = ExpiredLease::for_test(id2, expiry2);
    assert_eq!(
        store
            .revoke_lease_step(&mut replay_revoking, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id2).await.is_none());
    assert_eq!(store.range(point_query(ka)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(kb)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(kc)).await.unwrap().count, 0);

    let expiry3 = now_ms() + 60_000;
    let id3 = store.put_lease(60, expiry3).await.unwrap();
    let kt1 = b"/registry/pods/interleave-tail-1";
    let kt2 = b"/registry/pods/interleave-tail-2";
    store.cas_txn(leased_put(kt1, b"v1", 0, id3)).await.unwrap();
    let revoke_tx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
    let mut revoke_mtxn = store.new_txn(&revoke_tx);
    let mut handle3 = ExpiredLease::for_test(id3, expiry3);
    assert!(matches!(
        store
            .prepare_revoke_lease_step_for_test(&mut revoke_mtxn, handle3, 256, page_bytes)
            .await
            .unwrap(),
        WriteStep::Commit(RevokeStep::Done)
    ));
    drop(revoke_mtxn);
    store.cas_txn(leased_put(kt2, b"v2", 0, id3)).await.unwrap();
    assert_eq!(revoke_tx.commit().await.unwrap_err().code(), NOT_COMMITTED);
    assert_eq!(
        store
            .revoke_lease_step(&mut handle3, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id3).await.is_none());
    assert_eq!(store.range(point_query(kt1)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(kt2)).await.unwrap().count, 0);

    let expiry4 = now_ms() + 60_000;
    let id4 = store.put_lease(60, expiry4).await.unwrap();
    let id4_new = store.put_lease(60, now_ms() + 60_000).await.unwrap();
    let kr = b"/registry/pods/interleave-rebind";
    let r_kr = store
        .cas_txn(leased_put(kr, b"orig", 0, id4))
        .await
        .unwrap()
        .revision;
    let revoke_rebind_tx = store.cluster.db.tx(TxOp::LeaseRevoke).unwrap();
    let mut revoke_rebind_mtxn = store.new_txn(&revoke_rebind_tx);
    let mut handle4 = ExpiredLease::for_test(id4, expiry4);
    assert!(matches!(
        store
            .prepare_revoke_lease_step_for_test(&mut revoke_rebind_mtxn, handle4, 256, page_bytes)
            .await
            .unwrap(),
        WriteStep::Commit(RevokeStep::Done)
    ));
    drop(revoke_rebind_mtxn);
    let rebound = store
        .cas_txn(leased_put(kr, b"rebound", r_kr, id4_new))
        .await
        .unwrap();
    assert!(rebound.succeeded);
    assert_eq!(
        revoke_rebind_tx.commit().await.unwrap_err().code(),
        NOT_COMMITTED
    );
    assert_eq!(
        store
            .revoke_lease_step(&mut handle4, 256, page_bytes)
            .await
            .unwrap(),
        RevokeStep::Done
    );
    assert!(lease_record(&store, id4).await.is_none());
    let live_kr = store.range(point_query(kr)).await.unwrap();
    assert_eq!(live_kr.count, 1);
    assert_eq!(live_kr.kvs[0].value.as_ref(), b"rebound");
    assert_eq!(live_kr.kvs[0].lease, id4_new);
}

#[tokio::test]
async fn test_revoke_interleaved_budget() {
    let store = Arc::new(new_store().await);
    let expiry1 = now_ms() + 60_000;
    let id1 = store.put_lease(60, expiry1).await.unwrap();
    let id_other = store.put_lease(60, now_ms() + 60_000).await.unwrap();

    let k0 = b"/registry/pods/rev-bud-0";
    let k1 = b"/registry/pods/rev-bud-1";
    let k2 = b"/registry/pods/rev-bud-2";
    let k3 = b"/registry/pods/rev-bud-3";
    let k4 = b"/registry/pods/rev-bud-4";

    store.cas_txn(leased_put(k0, b"", 0, id1)).await.unwrap();
    let r1 = store
        .cas_txn(leased_put(k1, b"stale-del", 0, id1))
        .await
        .unwrap()
        .revision;
    store.cas_txn(delete_txn(k1, r1)).await.unwrap();
    store
        .cas_txn(leased_put(k2, b"alpha-val", 0, id1))
        .await
        .unwrap();
    let r3 = store
        .cas_txn(leased_put(k3, b"rebind-src", 0, id1))
        .await
        .unwrap()
        .revision;
    store
        .cas_txn(leased_put(k3, b"rebound-dst", r3, id_other))
        .await
        .unwrap();
    let commit1 = store.cluster.codec.versionstamp(id1);
    let attach_tx = store.cluster.db.tx(TxOp::TxnCas).unwrap();
    for stale in [k1.as_slice(), k3.as_slice()] {
        attach_tx.set(
            &store
                .cluster
                .layout
                .pack_lease_attachment_key(commit1, stale),
            &[],
        );
    }
    attach_tx.commit().await.unwrap();
    store
        .cas_txn(leased_put(k4, b"bravo-value", 0, id1))
        .await
        .unwrap();

    let rev_before = store.current_revision().await.unwrap();
    let (stop_tx, stopped) = tokio::sync::watch::channel(false);
    let watcher = Arc::new(crate::watcher::Watcher::new(
        Arc::clone(&store),
        Arc::clone(store.commit_tracker()),
        rev_before,
        stopped,
        crate::config::WatchConfig::default(),
    ));
    let publisher = tokio::spawn(crate::watcher::run_publisher(Arc::clone(&watcher)));
    let (session, mut receiver) = watcher.stream_with_capacity(8).split();
    session
        .create(crate::command::WatchCreate {
            filter: crate::command::WatchFilter {
                keys: crate::command::KeySpan::Range {
                    start: bytes::Bytes::from_static(b"/registry/pods/rev-bud-"),
                    end: bytes::Bytes::from_static(b"/registry/pods/rev-bud."),
                },
                prev_kv: true,
            },
            start_revision: 0,
            progress_notify: false,
        })
        .await
        .unwrap();
    let crate::watcher::StreamMsg::Created { watch_id, .. } =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected Created for lease revoke watch");
    };

    let est = |key: &[u8], val: &[u8]| {
        key.len() * 2 + val.len() + crate::command::REVOKE_EVENT_OVERHEAD_BYTES
    };
    let mut handle = ExpiredLease::for_test(id1, expiry1);
    let step1 = store
        .revoke_lease_step(&mut handle, 100, est(k0, b"") + est(k2, b"alpha-val") - 1)
        .await
        .unwrap();
    assert_eq!(step1, RevokeStep::Continue);
    assert!(!attachment_exists(&store, id1, k0).await);
    assert!(!attachment_exists(&store, id1, k1).await);
    assert!(attachment_exists(&store, id1, k2).await);
    assert!(attachment_exists(&store, id1, k3).await);
    assert!(attachment_exists(&store, id1, k4).await);
    assert_eq!(store.range(point_query(k2)).await.unwrap().count, 1);

    let crate::watcher::StreamMsg::Event {
        watch_id: ev_watch1,
        events: step1_events,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected live Delete event after step1");
    };
    assert_eq!(ev_watch1, watch_id);
    assert_eq!(step1_events.len(), 1);
    assert_eq!(step1_events[0].kind, crate::command::EventType::Delete);
    assert_eq!(step1_events[0].kv.key.as_ref(), k0);
    assert_eq!(
        step1_events[0].prev_kv.as_ref().unwrap().value.as_ref(),
        b""
    );
    let step1_rev = step1_events[0].kv.mod_revision;

    let step2 = store
        .revoke_lease_step(
            &mut handle,
            100,
            est(k2, b"alpha-val") + est(k4, b"bravo-value"),
        )
        .await
        .unwrap();
    assert_eq!(step2, RevokeStep::Done);
    assert!(lease_record(&store, id1).await.is_none());
    assert_eq!(store.range(point_query(k0)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(k2)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(k4)).await.unwrap().count, 0);
    assert_eq!(store.range(point_query(k3)).await.unwrap().count, 1);

    let mut step2_events = Vec::new();
    while step2_events.len() < 2 {
        let crate::watcher::StreamMsg::Event {
            watch_id: ev_watch2,
            events,
            ..
        } = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            panic!("expected live Delete events after step2");
        };
        assert_eq!(ev_watch2, watch_id);
        step2_events.extend(events);
    }
    assert_eq!(step2_events.len(), 2);
    assert!(step2_events[0].kv.mod_revision > step1_rev);
    assert_eq!(
        step2_events[0].kv.mod_revision,
        step2_events[1].kv.mod_revision
    );
    assert!(
        step2_events
            .iter()
            .all(|ev| ev.kind == crate::command::EventType::Delete)
    );
    let live_step2: Vec<(Vec<u8>, Vec<u8>)> = step2_events
        .into_iter()
        .map(|ev| (ev.kv.key.to_vec(), ev.prev_kv.unwrap().value.to_vec()))
        .collect();
    assert_eq!(
        live_step2,
        vec![
            (k2.to_vec(), b"alpha-val".to_vec()),
            (k4.to_vec(), b"bravo-value".to_vec()),
        ]
    );
    let _ = stop_tx.send(true);
    publisher.abort();
    drop(session);
    drop(receiver);

    let page = store
        .change_page(
            rev_before + 1,
            store.current_revision().await.unwrap(),
            None,
            true,
            crate::command::ChangePageLimit {
                page_bytes: 1024 * 1024,
                bucket_page: 64,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.events.len(), 3);
    assert!(page.events[0].kv.mod_revision < page.events[1].kv.mod_revision);
    assert_eq!(
        page.events[1].kv.mod_revision,
        page.events[2].kv.mod_revision
    );
    let deleted: Vec<(Vec<u8>, Vec<u8>)> = page
        .events
        .into_iter()
        .map(|ev| (ev.kv.key.to_vec(), ev.prev_kv.unwrap().value.to_vec()))
        .collect();
    assert_eq!(
        deleted,
        vec![
            (k0.to_vec(), b"".to_vec()),
            (k2.to_vec(), b"alpha-val".to_vec()),
            (k4.to_vec(), b"bravo-value".to_vec()),
        ]
    );
}

#[tokio::test]
async fn test_read_value_missing_chunks() {
    let store = new_store().await;
    let key = Bytes::from_static(b"/registry/pods/missing-chunks");
    let commit = store.cluster.codec.versionstamp(1);
    let tx = store.cluster.db.tx(TxOp::Range).unwrap();
    let err = read_value(&tx, &store.cluster.layout, &key, commit, 12, 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::DataLoss(_)));
}
