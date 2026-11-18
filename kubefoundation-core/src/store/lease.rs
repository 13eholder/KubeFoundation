use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use super::{CommitState, PendingCommit, ReceiptOutcome, Store, retry_commit, retry_write};
use crate::fdb::{MutationType, RangeOption, StreamingMode, Tx};
use crate::layout::{LatestRecord, LeaseRecord, REQUEST_KIND_GRANT};
use crate::metrics::{
    RecoveryKind, RetryReason, TxOp, record_commit_unknown, record_lessor_reap,
    record_revision_current,
};
use crate::rev::CommitVersion;
use crate::{Error, continue_key};

pub(crate) struct LeasePage {
    pub(crate) leases: Vec<(i64, CommitVersion)>,
    pub(crate) next: Option<Bytes>,
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock precedes Unix epoch")
        .as_millis()
        .try_into()
        .expect("Unix milliseconds fit i64")
}

impl Store {
    pub(crate) async fn grant_lease(&self, ttl: i64) -> Result<(i64, i64), Error> {
        if ttl > 9_000_000_000 {
            return Err(Error::LeaseTtlTooLarge);
        }
        let ttl = ttl.max(5);
        let guard = self.grant_seq.acquire();
        let max_attempts = self.db.max_attempts();
        let mut tx = self.db.tx(TxOp::LeaseGrant)?;
        for attempt in 1..=max_attempts {
            let mut pending = match self.prepare_grant(&tx, ttl, guard.seq()).await {
                Ok(pending) => pending,
                Err(error) => {
                    tx = retry_write(tx, error, attempt, max_attempts, RetryReason::Retryable)
                        .await?;
                    continue;
                }
            };
            let versionstamp = tx.get_versionstamp();
            match tx.commit().await {
                Ok(committed) => {
                    pending.state = CommitState::Committed;
                    if let Ok(stamp) = versionstamp.await {
                        let commit = CommitVersion::from_vs10(
                            stamp
                                .as_ref()
                                .try_into()
                                .expect("committed versionstamp contains 10 bytes"),
                        );
                        let revision = self.codec.to_revision(commit);
                        record_revision_current(revision);
                        return Ok((revision, pending.result));
                    }
                    record_commit_unknown(RecoveryKind::Grant);
                    tx = committed.reset();
                }
                Err(error) if error.is_retryable_not_committed() => {
                    tx = retry_commit(error, attempt, max_attempts).await?;
                    continue;
                }
                Err(error) if error.is_maybe_committed() => {
                    record_commit_unknown(RecoveryKind::Grant);
                    tx = error.on_error().await?;
                }
                Err(error) => return Err(error.into_error()),
            }
            match self
                .resolve_receipt(
                    tx,
                    REQUEST_KIND_GRANT,
                    RecoveryKind::Grant,
                    guard.seq(),
                    pending.state,
                    "committed grant missing from req receipts",
                )
                .await?
            {
                ReceiptOutcome::Committed(commit) => {
                    let revision = self.codec.to_revision(commit);
                    record_revision_current(revision);
                    return Ok((revision, pending.result));
                }
                ReceiptOutcome::Aborted(committed) => {
                    if attempt == max_attempts {
                        committed.timeout();
                        return Err(Error::Timeout);
                    }
                    tx = self.db.reopen_committed(committed)?;
                }
            }
        }
        unreachable!()
    }

    pub(super) async fn prepare_grant(
        &self,
        tx: &Tx,
        ttl: i64,
        seq: u64,
    ) -> Result<PendingCommit<i64>, Error> {
        futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
        )?;
        let ttl_ms = ttl.checked_mul(1000).ok_or(Error::LeaseTtlTooLarge)?;
        let expire_at_ms = now_ms()
            .checked_add(ttl_ms)
            .ok_or(Error::LeaseTtlTooLarge)?;
        self.prepare_receipt(tx, REQUEST_KIND_GRANT, seq)?;
        let record = LeaseRecord {
            expire_at_ms,
            expiring: false,
        };
        tx.atomic_op(
            &self.layout.pack_lease_record_versionstamped_key(),
            &record.encode(),
            MutationType::SetVersionstampedKey,
        );
        tx.atomic_op(
            &self
                .layout
                .pack_lease_expire_versionstamped_key(expire_at_ms),
            &[],
            MutationType::SetVersionstampedKey,
        );
        Ok(PendingCommit {
            result: ttl,
            state: CommitState::Unknown,
        })
    }

    pub(super) async fn check_lease(&self, tx: &Tx, id: i64) -> Result<(), Error> {
        if id == 0 {
            return Ok(());
        }
        if id < 0 {
            return Err(Error::LeaseNotFound);
        }
        let raw = tx
            .get(
                &self
                    .layout
                    .pack_lease_record_key(self.codec.versionstamp(id)),
                false,
            )
            .await?
            .ok_or(Error::LeaseNotFound)?;
        if LeaseRecord::decode(&raw)?.expiring {
            return Err(Error::LeaseNotFound);
        }
        Ok(())
    }

    pub(crate) async fn expired_leases(
        &self,
        cursor: Option<&[u8]>,
        cutoff: i64,
    ) -> Result<LeasePage, Error> {
        let (begin, end) = self.layout.lease_expire_range(cutoff);
        let begin = cursor.unwrap_or(&begin);
        if begin >= end.as_slice() {
            return Ok(LeasePage {
                leases: Vec::new(),
                next: None,
            });
        }
        let rows = self
            .db
            .read(TxOp::LeaseExpiredScan, |tx| {
                let end = end.as_slice();
                async move {
                    tx.get_range(
                        &RangeOption {
                            limit: Some(self.config.scan_batch),
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((begin, end))
                        },
                        1,
                        true,
                    )
                    .await
                    .map_err(Error::from)
                }
            })
            .await?;
        let next = if rows.more() {
            Some(continue_key(
                rows.last().expect("nonempty expiry page with more").key(),
            ))
        } else {
            None
        };
        let leases = rows
            .iter()
            .map(|row| self.layout.unpack_lease_expire_key(row.key()))
            .collect::<Result<_, _>>()?;
        Ok(LeasePage { leases, next })
    }

    pub(crate) async fn reap_lease(
        &self,
        expire_at_ms: i64,
        commit: CommitVersion,
        cutoff: i64,
    ) -> Result<(), Error> {
        let max_attempts = self.db.max_attempts();
        for _ in 0..self.config.scan_batch {
            let mut tx = self.db.tx(TxOp::LeaseReap)?;
            for attempt in 1..=max_attempts {
                let done = match self.prepare_reap(&tx, expire_at_ms, commit, cutoff).await {
                    Ok(done) => done,
                    Err(error) => {
                        match retry_write(tx, error, attempt, max_attempts, RetryReason::Retryable)
                            .await
                        {
                            Ok(next) => {
                                tx = next;
                                continue;
                            }
                            Err(err) => {
                                record_lessor_reap("error");
                                return Err(err);
                            }
                        }
                    }
                };
                match tx.commit().await {
                    Ok(_) => {
                        self.changes.notify_one();
                        if done {
                            record_lessor_reap("ok");
                            return Ok(());
                        }
                        break;
                    }
                    Err(error) => {
                        tx = match retry_commit(error, attempt, max_attempts).await {
                            Ok(next) => next,
                            Err(err) => {
                                record_lessor_reap("error");
                                return Err(err);
                            }
                        };
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) async fn prepare_reap(
        &self,
        tx: &Tx,
        expire_at_ms: i64,
        commit: CommitVersion,
        cutoff: i64,
    ) -> Result<bool, Error> {
        self.fence_leader(tx).await?;
        let lease_key = self.layout.pack_lease_record_key(commit);
        let expiry_key = self.layout.pack_lease_expire_key(expire_at_ms, commit);
        let Some(raw) = tx.get(&lease_key, false).await? else {
            tx.clear(&expiry_key);
            return Ok(true);
        };
        let mut record = LeaseRecord::decode(&raw)?;
        if record.expire_at_ms != expire_at_ms {
            return Err(Error::data_loss("lease expiry index mismatch", &lease_key));
        }
        if !record.expiring {
            if record.expire_at_ms > cutoff {
                return Ok(true);
            }
            record.expiring = true;
            tx.set(&lease_key, &record.encode());
            return Ok(false);
        }
        let key = {
            let bounds = self.layout.lease_attachment_range(commit);
            let rows = tx
                .get_range(
                    &RangeOption {
                        limit: Some(1),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((bounds.0.as_slice(), bounds.1.as_slice()))
                    },
                    1,
                    false,
                )
                .await?;
            match rows.first() {
                Some(row) => Some(self.layout.unpack_lease_attachment_key(commit, row.key())?),
                None => None,
            }
        };
        let Some(key) = key else {
            tx.clear(&expiry_key);
            tx.clear(&lease_key);
            return Ok(true);
        };

        let current = tx
            .get(&self.layout.pack_latest_key(&key), false)
            .await?
            .as_deref()
            .map(LatestRecord::decode)
            .transpose()?;
        if let Some(record) = current
            && !record.tombstone
            && record.lease == self.codec.to_revision(commit)
        {
            self.write_delete(tx, &key, &record)?;
        } else {
            tx.clear(&self.layout.pack_lease_attachment_key(commit, &key));
        }
        Ok(false)
    }
}
