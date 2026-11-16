use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use foundationdb::options::{ConflictRangeType, MutationType, StreamingMode};
use foundationdb::{RangeOption, Transaction};

use super::{
    CommitState, PendingCommit, SCAN_BATCH, Store, new_req_id, retry_commit, retry_recovery,
    retry_write,
};
use crate::{CommitVersion, Error, LRecord, LeaseRecord, MAX_ATTEMPTS, continue_key};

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

struct GrantReceiptGuard<'a> {
    store: &'a Store,
    req_id: [u8; 16],
}

impl Drop for GrantReceiptGuard<'_> {
    fn drop(&mut self) {
        self.store.retire_grant_receipt(self.req_id);
    }
}

impl Store {
    pub(crate) async fn grant_lease(&self, ttl: i64) -> Result<(i64, i64), Error> {
        if ttl > 9_000_000_000 {
            return Err(Error::LeaseTtlTooLarge);
        }
        let ttl = ttl.max(5);
        let req_id = new_req_id();
        let _receipt_guard = GrantReceiptGuard {
            store: self,
            req_id,
        };
        let mut tx = self.db.transaction()?;
        for attempt in 1..=MAX_ATTEMPTS {
            let mut pending = match self.prepare_grant(&tx, ttl, &req_id).await {
                Ok(pending) => pending,
                Err(error) => {
                    tx = retry_write(tx, error, attempt).await?;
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
                        return Ok((self.codec.from_commit(commit), pending.result));
                    }
                    tx = committed.reset();
                }
                Err(error) if error.is_retryable_not_committed() => {
                    tx = retry_commit(error, attempt).await?;
                    continue;
                }
                Err(error) if error.is_maybe_committed() => {
                    tx = error.on_error().await?;
                }
                Err(error) => return Err((*error).into()),
            }
            if let Some(commit) = self.resolve_grant(tx, &req_id, &pending).await? {
                return Ok((self.codec.from_commit(commit), pending.result));
            }
            if attempt == MAX_ATTEMPTS {
                return Err(Error::Timeout);
            }
            tx = self.db.transaction()?;
        }
        unreachable!()
    }

    pub(super) async fn prepare_grant(
        &self,
        tx: &Transaction,
        ttl: i64,
        req_id: &[u8; 16],
    ) -> Result<PendingCommit<i64>, Error> {
        let read_version = tx.get_read_version().await?;
        let ttl_ms = ttl.checked_mul(1000).ok_or(Error::LeaseTtlTooLarge)?;
        let expire_at_ms = now_ms()
            .checked_add(ttl_ms)
            .ok_or(Error::LeaseTtlTooLarge)?;
        let receipt_key = self.layout.pack_grant_receipt_key(self.member_id, req_id);
        tx.add_conflict_range(
            &receipt_key,
            &continue_key(&receipt_key),
            ConflictRangeType::Read,
        )?;
        let mut receipt_param = [0xFFu8; 14];
        receipt_param[10..14].copy_from_slice(&0u32.to_le_bytes());
        tx.atomic_op(
            &receipt_key,
            &receipt_param,
            MutationType::SetVersionstampedValue,
        );
        let record = LeaseRecord {
            expire_at_ms,
            expiring: false,
        };
        tx.atomic_op(
            &self.layout.pack_lease_versionstamped_key(),
            &record.encode(),
            MutationType::SetVersionstampedKey,
        );
        tx.atomic_op(
            &self.layout.pack_expiry_versionstamped_key(expire_at_ms),
            &[],
            MutationType::SetVersionstampedKey,
        );
        Ok(PendingCommit {
            read_version,
            result: ttl,
            state: CommitState::Unknown,
        })
    }

    pub(super) async fn find_grant_commit(
        &self,
        tx: &Transaction,
        req_id: &[u8; 16],
    ) -> Result<Option<CommitVersion>, Error> {
        let key = self.layout.pack_grant_receipt_key(self.member_id, req_id);
        let Some(raw) = tx.get(&key, false).await? else {
            return Ok(None);
        };
        let vs10: [u8; 10] = raw
            .as_ref()
            .try_into()
            .map_err(|_| Error::data_loss("bad grant receipt length", &key))?;
        Ok(Some(CommitVersion::from_vs10(&vs10)))
    }

    pub(super) async fn resolve_grant(
        &self,
        mut tx: Transaction,
        req_id: &[u8; 16],
        pending: &PendingCommit<i64>,
    ) -> Result<Option<CommitVersion>, Error> {
        loop {
            match self.find_grant_commit(&tx, req_id).await {
                Ok(Some(commit)) => return Ok(Some(commit)),
                Ok(None) => {}
                Err(error) => {
                    tx = retry_recovery(tx, error).await?;
                    continue;
                }
            }
            match pending.state {
                CommitState::Committed => panic!("committed grant missing from lease receipts"),
                CommitState::Unknown => {}
            }
            let receipt_key = self.layout.pack_grant_receipt_key(self.member_id, req_id);
            tx.add_conflict_range(
                &receipt_key,
                &continue_key(&receipt_key),
                ConflictRangeType::Write,
            )?;
            match tx.commit().await {
                Ok(_) => return Ok(None),
                Err(error) => tx = error.on_error().await?,
            }
        }
    }

    pub(super) async fn check_lease(&self, tx: &Transaction, id: i64) -> Result<(), Error> {
        if id == 0 {
            return Ok(());
        }
        if id < 0 {
            return Err(Error::LeaseNotFound);
        }
        let raw = tx
            .get(
                &self.layout.pack_lease_key(self.codec.versionstamp(id)),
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
        let (begin, end) = self.layout.expiry_range(cutoff);
        let begin = cursor.unwrap_or(&begin);
        if begin >= end.as_slice() {
            return Ok(LeasePage {
                leases: Vec::new(),
                next: None,
            });
        }
        let rows = self
            .db
            .read(|tx| {
                let end = end.as_slice();
                async move {
                    tx.get_range(
                        &RangeOption {
                            limit: Some(SCAN_BATCH),
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((begin, end))
                        },
                        1,
                        true,
                    )
                    .await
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
            .map(|row| self.layout.unpack_expiry_key(row.key()))
            .collect::<Result<_, _>>()?;
        Ok(LeasePage { leases, next })
    }

    pub(crate) async fn reap_lease(
        &self,
        expire_at_ms: i64,
        commit: CommitVersion,
        cutoff: i64,
    ) -> Result<(), Error> {
        for _ in 0..SCAN_BATCH {
            let req_id = new_req_id();
            let mut tx = self.db.transaction()?;
            for attempt in 1..=MAX_ATTEMPTS {
                let done = match self
                    .prepare_reap(&tx, expire_at_ms, commit, cutoff, &req_id)
                    .await
                {
                    Ok(done) => done,
                    Err(error) => {
                        tx = retry_write(tx, error, attempt).await?;
                        continue;
                    }
                };
                match tx.commit().await {
                    Ok(_) => {
                        self.changes.notify_one();
                        if done {
                            return Ok(());
                        }
                        break;
                    }
                    Err(error) => tx = retry_commit(error, attempt).await?,
                }
            }
        }
        Ok(())
    }

    pub(super) async fn prepare_reap(
        &self,
        tx: &Transaction,
        expire_at_ms: i64,
        commit: CommitVersion,
        cutoff: i64,
        req_id: &[u8; 16],
    ) -> Result<bool, Error> {
        let lease_key = self.layout.pack_lease_key(commit);
        let expiry_key = self.layout.pack_expiry_key(expire_at_ms, commit);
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
            let bounds = self.layout.attachment_range(commit);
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
                Some(row) => Some(self.layout.unpack_attachment_key(commit, row.key())?),
                None => None,
            }
        };
        let Some(key) = key else {
            tx.clear(&expiry_key);
            tx.clear(&lease_key);
            return Ok(true);
        };

        let current = tx
            .get(&self.layout.pack_l_key(&key), false)
            .await?
            .as_deref()
            .map(LRecord::decode)
            .transpose()?;
        if let Some(record) = current
            && !record.tombstone
            && record.lease == self.codec.from_commit(commit)
        {
            self.write_delete(tx, &key, req_id, &record)?;
        } else {
            tx.clear(&self.layout.pack_attachment_key(commit, &key));
        }
        Ok(false)
    }

    pub(crate) async fn clear_retired_grants(&self) -> Result<(), Error> {
        loop {
            let batch = self.take_retired_grants(SCAN_BATCH);
            if batch.is_empty() {
                return Ok(());
            }
            let mut tx = self.db.transaction()?;
            for attempt in 1..=MAX_ATTEMPTS {
                for req_id in &batch {
                    tx.clear(&self.layout.pack_grant_receipt_key(self.member_id, req_id));
                }
                match tx.commit().await {
                    Ok(_) => break,
                    Err(error) => match retry_commit(error, attempt).await {
                        Ok(next) => tx = next,
                        Err(err) => {
                            self.requeue_retired_grants(batch);
                            return Err(err);
                        }
                    },
                }
            }
        }
    }

    pub(crate) async fn clear_stale_grant_receipts(&self) -> Result<(), Error> {
        let (begin, end) = self.layout.stale_grant_receipt_range(self.member_id);
        let mut tx = self.db.transaction()?;
        for attempt in 1..=MAX_ATTEMPTS {
            tx.clear_range(&begin, &end);
            match tx.commit().await {
                Ok(_) => return Ok(()),
                Err(error) => tx = retry_commit(error, attempt).await?,
            }
        }
        unreachable!()
    }
}
