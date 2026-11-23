use std::collections::HashMap;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::write::{Plan, Protocol};
use super::{Mvcc, read_meta};
use crate::Error;
use crate::fdb::{CommitWitness, RangeOption, RecoveryPoll, StreamingMode, Tx};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, LatestRecord, Meta, OP_DELETE, encode_i64};
use crate::metrics::{RecoveryKind, TxOp, record_compactor_batch};
use crate::rev::CommitVersion;
use crate::util::continue_key;

enum BucketStep {
    Done,
    Cleared(Option<Vec<u8>>),
}

pub(super) struct CompactWitness<'a> {
    mvcc: &'a Mvcc,
    key: Vec<u8>,
    revision: i64,
}

impl<'a> CompactWitness<'a> {
    pub(super) fn new(mvcc: &'a Mvcc, revision: i64) -> Self {
        Self {
            mvcc,
            key: mvcc.cluster.layout.pack_meta_key(Meta::CompactRevision),
            revision,
        }
    }
}

impl CommitWitness for CompactWitness<'_> {
    type Committed = ();

    const NEEDS_VERSIONSTAMP: bool = false;

    fn kind(&self) -> RecoveryKind {
        RecoveryKind::Compact
    }

    fn barrier_key(&self) -> &[u8] {
        &self.key
    }

    fn from_versionstamp(_: Option<CommitVersion>) -> Self::Committed {}

    async fn probe(&self, tx: &Tx) -> Result<RecoveryPoll<Self::Committed>, Error> {
        let compact =
            read_meta(tx, &self.mvcc.cluster.layout, Meta::CompactRevision, false).await?;
        self.mvcc.advance_compact_revision(compact);
        if compact >= self.revision {
            Ok(RecoveryPoll::Committed(()))
        } else {
            Ok(RecoveryPoll::Pending)
        }
    }

    async fn fence(&self, tx: &Tx) -> Result<(), Error> {
        self.mvcc.fence_leader(tx).await
    }
}

impl Mvcc {
    pub(crate) async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let committed = self
            .write(
                TxOp::Compact,
                Protocol::CompactWitness { revision },
                &revision,
                |mvcc, &revision, txn| {
                    let fut = mvcc.prepare_compact(txn.tx(), revision);
                    Box::pin(async move { fut.await.map(Plan::Commit) })
                },
            )
            .await?;
        self.advance_compact_revision(revision);
        Ok(committed.value)
    }

    pub(crate) async fn compact_revision(&self) -> Result<i64, Error> {
        let compact = self
            .cluster
            .db
            .read(TxOp::Compact, |tx| async move {
                read_meta(&tx, &self.cluster.layout, Meta::CompactRevision, true).await
            })
            .await?;
        self.advance_compact_revision(compact);
        Ok(compact)
    }

    pub(crate) fn change_buckets(&self) -> usize {
        CHANGE_BUCKETS as usize
    }

    pub(crate) async fn reclaim_step(
        &self,
        bucket: i64,
        cursor: Option<&[u8]>,
        compact: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        if compact <= 0 {
            return Ok(None);
        }
        let end_commit = self.cluster.codec.versionstamp(compact);
        let (begin, end) = self
            .cluster
            .layout
            .change_bucket_compact_range(bucket, end_commit);
        let start = cursor.unwrap_or(&begin).to_vec();
        let bounds = (start, end);
        let res = self
            .write(
                TxOp::CompactReclaim,
                Protocol::Idempotent {
                    notify_committed: false,
                },
                &bounds,
                |mvcc, (start, end), txn| {
                    let fut = mvcc.prepare_reclaim_bucket(txn.tx(), start, end);
                    Box::pin(async move {
                        match fut.await {
                            Ok(BucketStep::Done) => Ok(Plan::Done(None)),
                            Ok(BucketStep::Cleared(next)) => Ok(Plan::Commit(Some(next))),
                            Err(err) => Err(err),
                        }
                    })
                },
            )
            .await;
        match res {
            Ok(committed) => match committed.value {
                None => Ok(None),
                Some(next) => {
                    record_compactor_batch("ok");
                    Ok(next)
                }
            },
            Err(err) => {
                record_compactor_batch("error");
                Err(err)
            }
        }
    }

    async fn prepare_reclaim_bucket(
        &self,
        tx: &Tx,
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
            let (_, commit, _) = self.cluster.layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value())?;
            if !change.prev_tombstone && change.prev_commit != CommitVersion::ZERO {
                let (val_begin, val_end) = self
                    .cluster
                    .layout
                    .value_version_range(&change.key, change.prev_commit);
                tx.clear_range(&val_begin, &val_end);
            }
            if change.op == OP_DELETE {
                let (val_begin, val_end) =
                    self.cluster.layout.value_version_range(&change.key, commit);
                tx.clear_range(&val_begin, &val_end);
                delete_candidates.insert(change.key, commit);
            } else {
                delete_candidates.remove(&change.key);
            }
        }

        let doomed = stream::iter(delete_candidates)
            .map(|(key, delete_commit)| async move {
                let latest_key = self.cluster.layout.pack_latest_key(&key);
                let Some(raw) = tx.get(&latest_key, false).await? else {
                    return Ok::<_, Error>(None);
                };
                let latest = LatestRecord::decode(&raw)?;
                Ok(
                    (latest.is_tombstone() && latest.mod_commit == delete_commit)
                        .then_some(latest_key),
                )
            })
            .buffered(self.config.scan_concurrency)
            .try_collect::<Vec<_>>()
            .await?;

        for latest_key in doomed.into_iter().flatten() {
            tx.clear(&latest_key);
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

    pub(super) async fn prepare_compact(&self, tx: &Tx, revision: i64) -> Result<i64, Error> {
        let (read_version, (), compact) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
            read_meta(tx, &self.cluster.layout, Meta::CompactRevision, false),
        )?;
        self.advance_compact_revision(compact);
        let current = self.cluster.codec.max_revision(read_version);
        if revision > current {
            return Err(Error::FutureRevision);
        }
        if revision <= compact {
            return Err(Error::Compacted);
        }
        tx.set(
            &self.cluster.layout.pack_meta_key(Meta::CompactRevision),
            &encode_i64(revision),
        );
        Ok(current)
    }
}
