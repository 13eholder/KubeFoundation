use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::value::read_kv;
use super::{Store, read_meta};
use crate::Error;
use crate::command::{Event, EventType, KeyFilter, KeyValue, event_bytes};
use crate::fdb::{RangeOption, StreamingMode, Tx};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, Meta, OP_PUT, ValueHeader, change_bucket};
use crate::metrics::TxOp;
use crate::rev::CommitVersion;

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

impl Store {
    pub(crate) async fn watch_head(&self) -> Result<(i64, i64), Error> {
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

    pub(crate) async fn watch_page(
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
            .map(|bucket| async move {
                let (begin, end) = self.cluster.layout.change_bucket_range(
                    bucket,
                    self.cluster.codec.versionstamp(start),
                    self.cluster.codec.versionstamp(target),
                );
                let batch = tx
                    .get_range(
                        &RangeOption {
                            limit: Some(limit.bucket_page),
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((begin.as_slice(), end.as_slice()))
                        },
                        1,
                        true,
                    )
                    .await?;
                let mut rows = Vec::with_capacity(batch.len());
                for row in batch.iter() {
                    let (_, commit) = self.cluster.layout.unpack_change_key(row.key())?;
                    let change = ChangeRecord::decode(row.value())?;
                    rows.push((commit, change));
                }
                let frontier = if batch.more() {
                    self.cluster
                        .codec
                        .to_revision(rows.last().expect("nonempty change page with more").0)
                } else {
                    target
                };
                Ok::<_, Error>((rows, frontier))
            })
            .buffered(self.config.scan_concurrency);

        let mut scans = std::pin::pin!(scans);
        let mut changes = Vec::new();
        while let Some((rows, frontier)) = scans.try_next().await? {
            page.revision = page.revision.min(frontier);
            changes.extend(rows);
        }
        changes.sort_unstable_by_key(|(commit, _)| *commit);

        let mut bytes = 0;
        for (commit, change) in changes {
            let revision = self.cluster.codec.to_revision(commit);
            if revision > page.revision {
                break;
            }
            if filter.is_some_and(|f| !f.matches(&change.key)) {
                continue;
            }
            let event = self.read_watch_event(tx, commit, change).await?;
            bytes += event_bytes(&event);
            page.events.push(event);
            if bytes >= limit.page_bytes {
                page.revision = revision;
                break;
            }
        }
        Ok(page)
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
