use std::collections::HashMap;

use bytes::Bytes;
use foundationdb::options::{ConflictRangeType, StreamingMode};
use foundationdb::{RangeOption, Transaction};
use futures::{StreamExt, TryStreamExt, stream};

use super::{
    CommitState, PendingCommit, Store, read_meta, retry_commit, retry_recovery, retry_write,
};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, LatestRecord, Meta, OP_DELETE, encode_i64};
use crate::rev::CommitVersion;
use crate::{Error, continue_key};

enum BucketStep {
    Done,
    Cleared(Option<Vec<u8>>),
}

impl Store {
    pub(crate) async fn compact(&self, revision: i64, physical: bool) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let max_attempts = self.db.max_attempts();
        let mut tx = self.db.transaction()?;
        for attempt in 1..=max_attempts {
            let pending = match self.prepare_compact(&tx, revision).await {
                Ok(pending) => pending,
                Err(error) => {
                    tx = retry_write(tx, error, attempt, max_attempts).await?;
                    continue;
                }
            };
            match tx.commit().await {
                Ok(_) => {
                    if physical {
                        self.compacted.notify_one();
                    }
                    return Ok(pending.result);
                }
                Err(error) if error.is_retryable_not_committed() => {
                    tx = retry_commit(error, attempt, max_attempts).await?;
                    continue;
                }
                Err(error) if error.is_maybe_committed() => {
                    tx = error.on_error().await?;
                }
                Err(error) => return Err((*error).into()),
            }
            if self.resolve_compact(tx, revision, &pending).await? {
                if physical {
                    self.compacted.notify_one();
                }
                return Ok(pending.result);
            }
            if attempt == max_attempts {
                return Err(Error::Timeout);
            }
            tx = self.db.transaction()?;
        }
        unreachable!()
    }

    pub(crate) async fn compact_revision(&self) -> Result<i64, Error> {
        self.db
            .read(|tx| async move {
                match read_meta(&tx, &self.layout, Meta::CompactRevision, true).await {
                    Err(Error::Fdb(error)) => Err(error),
                    result => Ok(result),
                }
            })
            .await?
    }

    pub(crate) async fn reclaim_compacted(&self) -> Result<i64, Error> {
        let compact = self.compact_revision().await?;
        if compact <= 0 {
            return Ok(compact);
        }
        let end_commit = self.codec.versionstamp(compact);
        stream::iter(0..CHANGE_BUCKETS as i64)
            .map(|bucket| self.reclaim_bucket(bucket, end_commit))
            .buffer_unordered(self.config.scan_concurrency)
            .try_collect::<()>()
            .await?;
        Ok(compact)
    }

    async fn reclaim_bucket(&self, bucket: i64, end_commit: CommitVersion) -> Result<(), Error> {
        let (mut cursor, end) = self.layout.change_bucket_compact_range(bucket, end_commit);
        let max_attempts = self.db.max_attempts();
        loop {
            let mut tx = self.db.transaction()?;
            for attempt in 1..=max_attempts {
                let step = match self.prepare_reclaim_bucket(&tx, &cursor, &end).await {
                    Ok(step) => step,
                    Err(error) => {
                        tx = retry_write(tx, error, attempt, max_attempts).await?;
                        continue;
                    }
                };
                match step {
                    BucketStep::Done => return Ok(()),
                    BucketStep::Cleared(next) => match tx.commit().await {
                        Ok(_) => match next {
                            Some(next) => {
                                cursor = next;
                                break;
                            }
                            None => return Ok(()),
                        },
                        Err(error) => tx = retry_commit(error, attempt, max_attempts).await?,
                    },
                }
            }
        }
    }

    async fn prepare_reclaim_bucket(
        &self,
        tx: &Transaction,
        cursor: &[u8],
        end: &[u8],
    ) -> Result<BucketStep, Error> {
        self.fence_leader(tx).await?;
        let batch = tx
            .get_range(
                &RangeOption {
                    limit: Some(self.config.compact_batch),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((cursor, end))
                },
                1,
                false,
            )
            .await?;
        if batch.is_empty() {
            return Ok(BucketStep::Done);
        }

        let mut delete_candidates: HashMap<Bytes, CommitVersion> = HashMap::new();
        for row in batch.iter() {
            let (_, commit) = self.layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value())?;
            if !change.prev_tombstone && change.prev_commit != CommitVersion::ZERO {
                let (vb, ve) = self
                    .layout
                    .value_version_range(&change.key, change.prev_commit);
                tx.clear_range(&vb, &ve);
            }
            if change.op == OP_DELETE {
                let (vb, ve) = self.layout.value_version_range(&change.key, commit);
                tx.clear_range(&vb, &ve);
                delete_candidates.insert(change.key, commit);
            } else {
                delete_candidates.remove(&change.key);
            }
        }

        let doomed = stream::iter(delete_candidates)
            .map(|(key, delete_commit)| async move {
                let l_key = self.layout.pack_latest_key(&key);
                let Some(raw) = tx.get(&l_key, false).await? else {
                    return Ok::<_, Error>(None);
                };
                let latest = LatestRecord::decode(&raw)?;
                Ok((latest.tombstone && latest.mod_commit == delete_commit).then_some(l_key))
            })
            .buffered(self.config.scan_concurrency)
            .try_collect::<Vec<_>>()
            .await?;

        for l_key in doomed.into_iter().flatten() {
            tx.clear(&l_key);
        }

        let next = if batch.more() {
            let last = batch
                .last()
                .ok_or_else(|| Error::data_loss("empty compact batch with more", b""))?;
            Some(continue_key(last.key()).to_vec())
        } else {
            None
        };
        let clear_end = next.as_deref().unwrap_or(end);
        tx.clear_range(cursor, clear_end);
        Ok(BucketStep::Cleared(next))
    }

    pub(super) async fn prepare_compact(
        &self,
        tx: &Transaction,
        revision: i64,
    ) -> Result<PendingCommit<i64>, Error> {
        let (read_version, (), compact) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
            read_meta(tx, &self.layout, Meta::CompactRevision, false),
        )?;
        let current = self.codec.rv_upper(read_version);
        if revision > current {
            return Err(Error::FutureRevision);
        }
        if revision <= compact {
            return Err(Error::Compacted);
        }
        tx.set(
            &self.layout.pack_meta_key(Meta::CompactRevision),
            &encode_i64(revision),
        );
        Ok(PendingCommit {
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
        let key = self.layout.pack_meta_key(Meta::CompactRevision);
        loop {
            match read_meta(&tx, &self.layout, Meta::CompactRevision, false).await {
                Ok(compact) if compact >= revision => return Ok(true),
                Ok(_) => {}
                Err(error) => {
                    tx = retry_recovery(tx, error).await?;
                    continue;
                }
            }
            if let Err(error) = self.fence_leader(&tx).await {
                match error {
                    Error::Fdb(fdb_err) => {
                        tx = tx.on_error(fdb_err).await?;
                        continue;
                    }
                    other => return Err(other),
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
