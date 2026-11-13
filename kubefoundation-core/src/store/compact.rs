use foundationdb::Transaction;
use foundationdb::options::ConflictRangeType;

use crate::error::Error;
use crate::fdb::MAX_ATTEMPTS;
use crate::layout::{Meta, continue_key, encode_i64};
use crate::store::{
    CommitState, PendingCommit, Store, read_meta, retry_commit, retry_recovery, retry_write,
};

impl Store {
    pub async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let mut tx = self.db.transaction()?;
        for attempt in 1..=MAX_ATTEMPTS {
            let pending = match self.prepare_compact(&tx, revision).await {
                Ok(pending) => pending,
                Err(error) => {
                    tx = retry_write(tx, error, attempt).await?;
                    continue;
                }
            };
            match tx.commit().await {
                Ok(_) => return Ok(pending.result),
                Err(error) if error.is_retryable_not_committed() => {
                    tx = retry_commit(error, attempt).await?;
                    continue;
                }
                Err(error) if error.is_maybe_committed() => {
                    tx = error.on_error().await?;
                }
                Err(error) => return Err((*error).into()),
            }
            if self.resolve_compact(tx, revision, &pending).await? {
                return Ok(pending.result);
            }
            if attempt == MAX_ATTEMPTS {
                return Err(Error::Timeout);
            }
            tx = self.db.transaction()?;
        }
        unreachable!()
    }

    pub(super) async fn prepare_compact(
        &self,
        tx: &Transaction,
        revision: i64,
    ) -> Result<PendingCommit<i64>, Error> {
        let read_version = tx.get_read_version().await?;
        let current = self.codec.rv_upper(read_version);
        let compact = read_meta(tx, &self.layout, Meta::CompactRev, false).await?;
        if revision > current {
            return Err(Error::FutureRevision);
        }
        if revision <= compact {
            return Err(Error::Compacted);
        }
        tx.set(
            &self.layout.pack_m_key(Meta::CompactRev),
            &encode_i64(revision),
        );
        Ok(PendingCommit {
            read_version,
            result: current,
            state: CommitState::Unknown,
        })
    }

    pub(super) async fn resolve_compact(
        &self,
        mut tx: Transaction,
        revision: i64,
        pending: &PendingCommit<i64>,
    ) -> Result<bool, Error> {
        let key = self.layout.pack_m_key(Meta::CompactRev);
        loop {
            match read_meta(&tx, &self.layout, Meta::CompactRev, false).await {
                Ok(compact) if compact >= revision => return Ok(true),
                Ok(_) => {}
                Err(error) => {
                    tx = retry_recovery(tx, error).await?;
                    continue;
                }
            }
            match pending.state {
                CommitState::Committed => panic!("committed compaction watermark missing"),
                CommitState::Unknown => {}
            }
            tx.add_conflict_range(&key, &continue_key(&key), ConflictRangeType::Write)?;
            match tx.commit().await {
                Ok(_) => return Ok(false),
                Err(error) => {
                    tx = error.on_error().await?;
                }
            }
        }
    }
}
