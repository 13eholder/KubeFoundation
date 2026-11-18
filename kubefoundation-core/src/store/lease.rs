use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use super::{ReceiptWitness, Store};
use crate::Error;
use crate::fdb::{
    MutationType, RangeOption, StreamingMode, Tx, WitnessPlan, WitnessStep, WriteStep,
};
use crate::layout::{LatestRecord, LeaseRecord};
use crate::metrics::{RecoveryKind, TxOp, record_lessor_reap, record_revision_current};
use crate::rev::CommitVersion;
use crate::util::continue_key;

const MIN_LEASE_TTL_SECS: i64 = 5;
const MAX_LEASE_TTL_SECS: i64 = 9_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReapStep {
    Done,
    Continue,
    Deleted,
}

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
        if ttl > MAX_LEASE_TTL_SECS {
            return Err(Error::LeaseTtlTooLarge);
        }
        let ttl = ttl.max(MIN_LEASE_TTL_SECS);
        let guard = self.receipt_seq.acquire();
        let witness = ReceiptWitness::new(self, RecoveryKind::Grant, guard.seq());
        let mut writer = self.cluster.db.write_tx(TxOp::LeaseGrant)?;
        loop {
            let res = self
                .prepare_grant(writer.tx(), ttl, &witness)
                .await
                .map(WitnessPlan::Commit);
            match writer.step_witnessed(&witness, res).await? {
                WitnessStep::Done(res) => return Ok(res),
                WitnessStep::Committed(ttl, commit) => {
                    let revision = self.cluster.codec.to_revision(commit);
                    record_revision_current(revision);
                    return Ok((revision, ttl));
                }
                WitnessStep::Retry => {}
            }
        }
    }

    pub(super) async fn prepare_grant(
        &self,
        tx: &Tx,
        ttl: i64,
        receipt: &ReceiptWitness<'_>,
    ) -> Result<i64, Error> {
        futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
        )?;
        let ttl_ms = ttl.checked_mul(1000).ok_or(Error::LeaseTtlTooLarge)?;
        let expire_at_ms = now_ms()
            .checked_add(ttl_ms)
            .ok_or(Error::LeaseTtlTooLarge)?;
        receipt.prepare(tx)?;
        let record = LeaseRecord {
            expire_at_ms,
            expiring: false,
        };
        tx.atomic_op(
            &self.cluster.layout.pack_lease_record_versionstamped_key(),
            &record.encode(),
            MutationType::SetVersionstampedKey,
        );
        tx.atomic_op(
            &self
                .cluster
                .layout
                .pack_lease_expire_versionstamped_key(expire_at_ms),
            &[],
            MutationType::SetVersionstampedKey,
        );
        Ok(ttl)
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
                    .cluster
                    .layout
                    .pack_lease_record_key(self.cluster.codec.versionstamp(id)),
                false,
            )
            .await?
            .ok_or(Error::LeaseNotFound)?;
        if LeaseRecord::decode(&raw)?.expiring {
            return Err(Error::LeaseNotFound);
        }
        Ok(())
    }

    pub(crate) async fn scan_expired_leases(
        &self,
        cursor: Option<&[u8]>,
        cutoff: i64,
    ) -> Result<LeasePage, Error> {
        let (begin, end) = self.cluster.layout.lease_expire_range(cutoff);
        let begin = cursor.unwrap_or(&begin);
        if begin >= end.as_slice() {
            return Ok(LeasePage {
                leases: Vec::new(),
                next: None,
            });
        }
        let rows = self
            .cluster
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
            .map(|row| self.cluster.layout.unpack_lease_expire_key(row.key()))
            .collect::<Result<_, _>>()?;
        Ok(LeasePage { leases, next })
    }

    pub(crate) async fn reap_lease(
        &self,
        expire_at_ms: i64,
        commit: CommitVersion,
        cutoff: i64,
    ) -> Result<(), Error> {
        for _ in 0..self.config.reap_batch {
            let mut writer = match self.cluster.db.write_tx(TxOp::LeaseReap) {
                Ok(writer) => writer,
                Err(err) => {
                    record_lessor_reap("error");
                    return Err(err);
                }
            };
            let step = loop {
                let res = self
                    .prepare_reap(writer.tx(), expire_at_ms, commit, cutoff)
                    .await
                    .map(WriteStep::Commit);
                match writer.step(res).await {
                    Ok(Some(step)) => break step,
                    Ok(None) => {}
                    Err(err) => {
                        record_lessor_reap("error");
                        return Err(err);
                    }
                }
            };
            match step {
                ReapStep::Done => {
                    record_lessor_reap("ok");
                    return Ok(());
                }
                ReapStep::Deleted => self.notify_changes(),
                ReapStep::Continue => {}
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
    ) -> Result<ReapStep, Error> {
        self.fence_leader(tx).await?;
        let lease_key = self.cluster.layout.pack_lease_record_key(commit);
        let expiry_key = self
            .cluster
            .layout
            .pack_lease_expire_key(expire_at_ms, commit);
        let Some(raw) = tx.get(&lease_key, false).await? else {
            tx.clear(&expiry_key);
            return Ok(ReapStep::Done);
        };
        let mut record = LeaseRecord::decode(&raw)?;
        if record.expire_at_ms != expire_at_ms {
            return Err(Error::data_loss("lease expiry index mismatch", &lease_key));
        }
        if !record.expiring {
            if record.expire_at_ms > cutoff {
                return Ok(ReapStep::Done);
            }
            record.expiring = true;
            tx.set(&lease_key, &record.encode());
            return Ok(ReapStep::Continue);
        }
        let key = {
            let bounds = self.cluster.layout.lease_attachment_range(commit);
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
                Some(row) => Some(
                    self.cluster
                        .layout
                        .unpack_lease_attachment_key(commit, row.key())?,
                ),
                None => None,
            }
        };
        let Some(key) = key else {
            tx.clear(&expiry_key);
            tx.clear(&lease_key);
            return Ok(ReapStep::Done);
        };

        let current = tx
            .get(&self.cluster.layout.pack_latest_key(&key), false)
            .await?
            .as_deref()
            .map(LatestRecord::decode)
            .transpose()?;
        if let Some(record) = current
            && !record.is_tombstone()
            && record.header.lease == self.cluster.codec.to_revision(commit)
        {
            self.write_delete(tx, &key, &record)?;
            Ok(ReapStep::Deleted)
        } else {
            tx.clear(&self.cluster.layout.pack_lease_attachment_key(commit, &key));
            Ok(ReapStep::Continue)
        }
    }
}
