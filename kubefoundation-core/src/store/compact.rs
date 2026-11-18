use std::collections::HashMap;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::{Store, read_meta};
use crate::Error;
use crate::fdb::{
    CommitWitness, RangeOption, RecoveryPoll, StreamingMode, Tx, WitnessPlan, WitnessStep,
    WriteStep,
};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, LatestRecord, Meta, OP_DELETE, encode_i64};
use crate::metrics::{RecoveryKind, TxOp, record_compactor_batch};
use crate::rev::CommitVersion;
use crate::util::continue_key;

enum BucketStep {
    Done,
    Cleared(Option<Vec<u8>>),
}

pub(super) struct CompactWitness<'a> {
    store: &'a Store,
    key: Vec<u8>,
    revision: i64,
}

impl<'a> CompactWitness<'a> {
    pub(super) fn new(store: &'a Store, revision: i64) -> Self {
        Self {
            store,
            key: store.cluster.layout.pack_meta_key(Meta::CompactRevision),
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
            read_meta(tx, &self.store.cluster.layout, Meta::CompactRevision, false).await?;
        if compact >= self.revision {
            Ok(RecoveryPoll::Committed(()))
        } else {
            Ok(RecoveryPoll::Pending)
        }
    }

    async fn fence(&self, tx: &Tx) -> Result<(), Error> {
        self.store.fence_leader(tx).await
    }
}

impl Store {
    pub(crate) async fn compact(&self, revision: i64, physical: bool) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let witness = CompactWitness::new(self, revision);
        let mut writer = self.cluster.db.write_tx(TxOp::Compact)?;
        loop {
            let res = self
                .prepare_compact(writer.tx(), revision)
                .await
                .map(WitnessPlan::Commit);
            match writer.step_witnessed(&witness, res).await? {
                WitnessStep::Done(current) => return Ok(current),
                WitnessStep::Committed(current, ()) => {
                    if physical {
                        self.compacted.notify_one();
                    }
                    return Ok(current);
                }
                WitnessStep::Retry => {}
            }
        }
    }

    pub(crate) async fn compact_revision(&self) -> Result<i64, Error> {
        self.cluster
            .db
            .read(TxOp::Compact, |tx| async move {
                read_meta(&tx, &self.cluster.layout, Meta::CompactRevision, true).await
            })
            .await
    }

    pub(crate) async fn reclaim_compacted(&self, compact: i64) -> Result<(), Error> {
        if compact <= 0 {
            return Ok(());
        }
        let end_commit = self.cluster.codec.versionstamp(compact);
        stream::iter(0..CHANGE_BUCKETS as i64)
            .map(|bucket| self.reclaim_bucket(bucket, end_commit))
            .buffer_unordered(self.config.scan_concurrency)
            .try_collect::<()>()
            .await
    }

    async fn reclaim_bucket(&self, bucket: i64, end_commit: CommitVersion) -> Result<(), Error> {
        let (mut cursor, end) = self
            .cluster
            .layout
            .change_bucket_compact_range(bucket, end_commit);
        loop {
            let mut writer = match self.cluster.db.write_tx(TxOp::CompactReclaim) {
                Ok(writer) => writer,
                Err(err) => {
                    record_compactor_batch("error");
                    return Err(err);
                }
            };
            let step = loop {
                let res = match self
                    .prepare_reclaim_bucket(writer.tx(), &cursor, &end)
                    .await
                {
                    Ok(BucketStep::Done) => Ok(WriteStep::Done(None)),
                    Ok(BucketStep::Cleared(next)) => Ok(WriteStep::Commit(Some(next))),
                    Err(err) => Err(err),
                };
                match writer.step(res).await {
                    Ok(Some(step)) => break step,
                    Ok(None) => {}
                    Err(err) => {
                        record_compactor_batch("error");
                        return Err(err);
                    }
                }
            };
            match step {
                None => return Ok(()),
                Some(next) => {
                    record_compactor_batch("ok");
                    match next {
                        Some(next) => cursor = next,
                        None => return Ok(()),
                    }
                }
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
            let (_, commit) = self.cluster.layout.unpack_change_key(row.key())?;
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
