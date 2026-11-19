use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::value::read_kv;
use super::{Mvcc, read_meta};
use crate::Error;
use crate::command::{Event, EventType, KeyFilter, KeyValue, event_bytes};
use crate::fdb::{RangeOption, StreamingMode, Tx};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, Meta, OP_PUT, ValueHeader, change_bucket};
use crate::metrics::TxOp;
use crate::rev::CommitVersion;
use crate::util::continue_key;

#[derive(Debug, Clone, Copy)]
pub(crate) struct WatchPageLimit {
    pub(crate) page_bytes: usize,
    pub(crate) bucket_page: usize,
}

#[derive(Debug)]
pub(crate) struct WatchPage {
    pub(crate) events: Vec<Event>,
    pub(crate) revision: i64,
    pub(crate) compact_revision: i64,
}

impl Mvcc {
    pub(crate) async fn change_head(&self) -> Result<(i64, i64), Error> {
        self.cluster
            .db
            .read(TxOp::WatchHead, |tx| async move {
                let current = self
                    .cluster
                    .codec
                    .max_revision(tx.get_read_version().await?);
                let compact =
                    read_meta(&tx, &self.cluster.layout, Meta::CompactRevision, true).await?;
                Ok((current, compact))
            })
            .await
    }

    pub(crate) async fn change_page(
        &self,
        start: i64,
        target: i64,
        filter: Option<&KeyFilter>,
        limit: WatchPageLimit,
    ) -> Result<WatchPage, Error> {
        self.cluster
            .db
            .read(TxOp::WatchPage, |tx| async move {
                self.read_watch_page(&tx, start, target, filter, limit)
                    .await
            })
            .await
    }

    async fn read_watch_page(
        &self,
        tx: &Tx,
        start: i64,
        target: i64,
        filter: Option<&KeyFilter>,
        limit: WatchPageLimit,
    ) -> Result<WatchPage, Error> {
        let current = self
            .cluster
            .codec
            .max_revision(tx.get_read_version().await?);
        let compact = read_meta(tx, &self.cluster.layout, Meta::CompactRevision, true).await?;
        let target = target.min(current);
        let mut page = WatchPage {
            events: Vec::new(),
            revision: target,
            compact_revision: compact,
        };
        if start < compact {
            page.revision = compact - 1;
            return Ok(page);
        }
        if start > target {
            return Ok(page);
        }
        let point = filter.and_then(KeyFilter::point_key).map(change_bucket);
        let buckets = point.map_or(0..CHANGE_BUCKETS as i64, |bucket| bucket..bucket + 1);

        let scans = stream::iter(buckets)
            .map(|bucket| self.read_bucket_page(tx, bucket, start, target, limit.bucket_page))
            .buffered(self.config.scan_concurrency);

        let mut scans = std::pin::pin!(scans);
        let mut changes = Vec::new();
        while let Some((rows, frontier)) = scans.try_next().await? {
            page.revision = page.revision.min(frontier);
            changes.extend(rows);
        }
        changes.sort_unstable_by_key(|(commit, seq, _)| (*commit, *seq));

        let mut bytes = 0;
        let mut cutoff_rev = None;
        for (commit, _, change) in changes {
            let revision = self.cluster.codec.to_revision(commit);
            if revision > page.revision {
                break;
            }
            if let Some(cutoff) = cutoff_rev
                && revision > cutoff
            {
                page.revision = cutoff;
                break;
            }
            if filter.is_some_and(|f| !f.matches(&change.key)) {
                continue;
            }
            let event = self.read_watch_event(tx, commit, change).await?;
            bytes += event_bytes(&event);
            page.events.push(event);
            if cutoff_rev.is_none() && bytes >= limit.page_bytes {
                cutoff_rev = Some(revision);
            }
        }
        if let Some(cutoff) = cutoff_rev {
            page.revision = cutoff;
        }
        Ok(page)
    }

    async fn read_bucket_page(
        &self,
        tx: &Tx,
        bucket: i64,
        start: i64,
        target: i64,
        bucket_page: usize,
    ) -> Result<(Vec<(CommitVersion, u16, ChangeRecord)>, i64), Error> {
        let (begin, end) = self.cluster.layout.change_bucket_range(
            bucket,
            self.cluster.codec.versionstamp(start),
            self.cluster.codec.versionstamp(target),
        );
        let mut batch = tx
            .get_range(
                &RangeOption {
                    limit: Some(bucket_page),
                    mode: StreamingMode::WantAll,
                    ..RangeOption::from((begin.as_slice(), end.as_slice()))
                },
                1,
                true,
            )
            .await?;
        let mut rows = Vec::with_capacity(batch.len());
        for row in batch.iter() {
            let (_, commit, seq) = self.cluster.layout.unpack_change_key(row.key())?;
            let change = ChangeRecord::decode(row.value())?;
            rows.push((commit, seq, change));
        }
        if !batch.more() {
            return Ok((rows, target));
        }
        let first_commit = rows.first().expect("nonempty change page with more").0;
        let last_commit = rows.last().expect("nonempty change page with more").0;
        let last_rev = self.cluster.codec.to_revision(last_commit);
        if first_commit != last_commit {
            return Ok((rows, last_rev - 1));
        }
        let commit_end = self
            .cluster
            .layout
            .change_bucket_commit_end(bucket, last_commit);
        let mut cursor = continue_key(batch.last().expect("nonempty change page with more").key());
        while batch.more() {
            batch = tx
                .get_range(
                    &RangeOption {
                        limit: Some(bucket_page),
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((cursor.as_ref(), commit_end.as_slice()))
                    },
                    1,
                    true,
                )
                .await?;
            for row in batch.iter() {
                let (_, commit, seq) = self.cluster.layout.unpack_change_key(row.key())?;
                let change = ChangeRecord::decode(row.value())?;
                rows.push((commit, seq, change));
            }
            if batch.more() {
                cursor = continue_key(batch.last().expect("nonempty change page with more").key());
            }
        }
        Ok((rows, last_rev))
    }

    async fn read_watch_event(
        &self,
        tx: &Tx,
        commit: CommitVersion,
        change: ChangeRecord,
    ) -> Result<Event, Error> {
        let revision = self.cluster.codec.to_revision(commit);
        let current = async {
            if change.op == OP_PUT {
                self.read_watch_value(tx, &change.key, commit).await
            } else {
                Ok(KeyValue {
                    key: change.key.clone(),
                    create_revision: 0,
                    mod_revision: revision,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                })
            }
        };
        let previous = async {
            if change.prev_commit == CommitVersion::ZERO || change.prev_tombstone {
                Ok(None)
            } else {
                self.read_watch_value(tx, &change.key, change.prev_commit)
                    .await
                    .map(Some)
            }
        };
        let (kv, prev_kv) = futures::try_join!(current, previous)?;
        Ok(Event {
            kind: if change.op == OP_PUT {
                EventType::Put
            } else {
                EventType::Delete
            },
            kv,
            prev_kv,
        })
    }

    async fn read_watch_value(
        &self,
        tx: &Tx,
        key: &Bytes,
        commit: CommitVersion,
    ) -> Result<KeyValue, Error> {
        let raw = tx
            .get(&self.cluster.layout.pack_value_key(key, commit, 0), true)
            .await?
            .ok_or_else(|| Error::data_loss("missing watch value header", key))?;
        let header = ValueHeader::decode(&raw)?;
        let meta = header
            .view(commit, self.cluster.codec.to_revision(commit))
            .ok_or_else(|| Error::data_loss("unexpected tombstone in watch value", key))?;
        read_kv(tx, &self.cluster.layout, key, &meta, true).await
    }
}
