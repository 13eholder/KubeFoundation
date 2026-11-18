use super::{Store, retry_commit, retry_recovery, retry_write};
use crate::Error;
use crate::fdb::{MutationType, Tx, TxCommitted};
use crate::layout::{REQUEST_KIND_CAS, REQUEST_KIND_GRANT, REQUEST_RECEIPT_LEN};
use crate::metrics::{RecoveryKind, RecoveryOutcome, RetryReason, TxOp, record_commit_recovery};
use crate::rev::CommitVersion;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CommitState {
    Unknown,
    Committed,
}

pub(super) enum ReceiptOutcome {
    Committed(CommitVersion),
    Aborted(TxCommitted),
}

pub(super) struct PendingCommit<T> {
    pub(super) result: T,
    pub(super) state: CommitState,
}

impl Store {
    pub(crate) async fn clear_req_receipts(
        &self,
        grant_safe: u64,
        cas_safe: u64,
    ) -> Result<(), Error> {
        let (grant_begin, grant_end) =
            self.layout
                .req_clear_range(REQUEST_KIND_GRANT, self.epoch, grant_safe);
        let (cas_begin, cas_end) =
            self.layout
                .req_clear_range(REQUEST_KIND_CAS, self.epoch, cas_safe);
        let max_attempts = self.db.max_attempts();
        let mut tx = self.db.tx(TxOp::ReceiptGc)?;
        for attempt in 1..=max_attempts {
            if let Err(error) = self.fence_leader(&tx).await {
                tx = retry_write(tx, error, attempt, max_attempts, RetryReason::FenceRetry).await?;
                continue;
            }
            tx.clear_range(&grant_begin, &grant_end);
            tx.clear_range(&cas_begin, &cas_end);
            match tx.commit().await {
                Ok(_) => return Ok(()),
                Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
            }
        }
        unreachable!()
    }

    pub(super) fn prepare_receipt(&self, tx: &Tx, kind: i64, seq: u64) -> Result<(), Error> {
        let key = self.layout.pack_req_key(kind, self.epoch, seq);
        tx.add_read_conflict(&key)?;
        let mut param = [0xFFu8; REQUEST_RECEIPT_LEN + 4];
        param[REQUEST_RECEIPT_LEN..].copy_from_slice(&0u32.to_le_bytes());
        tx.atomic_op(&key, &param, MutationType::SetVersionstampedValue);
        Ok(())
    }

    pub(super) async fn find_receipt(
        &self,
        tx: &Tx,
        kind: i64,
        seq: u64,
    ) -> Result<Option<CommitVersion>, Error> {
        let key = self.layout.pack_req_key(kind, self.epoch, seq);
        let Some(raw) = tx.get(&key, false).await? else {
            return Ok(None);
        };
        let vs10: [u8; REQUEST_RECEIPT_LEN] = raw
            .as_ref()
            .try_into()
            .map_err(|_| Error::data_loss("bad req receipt length", &key))?;
        Ok(Some(CommitVersion::from_vs10(&vs10)))
    }

    pub(super) async fn resolve_receipt(
        &self,
        mut tx: Tx,
        kind: i64,
        recovery_kind: RecoveryKind,
        seq: u64,
        state: CommitState,
        missing_msg: &str,
    ) -> Result<ReceiptOutcome, Error> {
        let key = self.layout.pack_req_key(kind, self.epoch, seq);
        loop {
            match self.find_receipt(&tx, kind, seq).await {
                Ok(Some(commit)) => {
                    tx.ok();
                    record_commit_recovery(recovery_kind, RecoveryOutcome::Committed);
                    return Ok(ReceiptOutcome::Committed(commit));
                }
                Ok(None) => {}
                Err(error) => {
                    tx = match retry_recovery(tx, error).await {
                        Ok(tx) => tx,
                        Err(err) => {
                            record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                            return Err(err);
                        }
                    };
                    continue;
                }
            }
            if let Err(error) = self.fence_leader(&tx).await {
                match error {
                    Error::Fdb(fdb_err) => {
                        tx = match tx.on_error(fdb_err, RetryReason::FenceRetry).await {
                            Ok(tx) => tx,
                            Err(err) => {
                                record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                                return Err(err.into());
                            }
                        };
                        continue;
                    }
                    other => {
                        let outcome = if matches!(other, Error::LeadershipLost) {
                            RecoveryOutcome::LeadershipLost
                        } else {
                            RecoveryOutcome::Error
                        };
                        record_commit_recovery(recovery_kind, outcome);
                        tx.fail(&other);
                        return Err(other);
                    }
                }
            }
            match state {
                CommitState::Committed => panic!("{missing_msg}"),
                CommitState::Unknown => {}
            }
            if let Err(error) = tx.add_write_conflict(&key) {
                record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                tx.fail(&error);
                return Err(error);
            }
            match tx.commit().await {
                Ok(committed) => {
                    record_commit_recovery(recovery_kind, RecoveryOutcome::Aborted);
                    return Ok(ReceiptOutcome::Aborted(committed));
                }
                Err(error) => {
                    tx = match error.on_error().await {
                        Ok(tx) => tx,
                        Err(err) => {
                            record_commit_recovery(recovery_kind, RecoveryOutcome::Error);
                            return Err(err.into());
                        }
                    };
                }
            }
        }
    }
}
