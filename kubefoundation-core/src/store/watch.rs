use bytes::Bytes;
use foundationdb::options::StreamingMode;
use foundationdb::{RangeOption, Transaction};
use futures::{StreamExt, TryStreamExt, stream};

use crate::layout::C_BUCKETS;
use crate::{
    CRecord, CommitVersion, Error, Event, EventType, KeyValue, Meta, OP_DELETE, OP_PUT, VHeader,
    c_bucket,
};

use super::{SCAN_CONCURRENCY, Store, read_meta, read_value};

const BUCKET_PAGE: usize = 16;
const PAGE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_EVENT_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct WatchPage {
    pub(crate) events: Vec<Event>,
    pub(crate) revision: i64,
    pub(crate) compact_revision: i64,
}

pub(crate) fn matches_key(key: &[u8], start: &[u8], end: &[u8]) -> bool {
    if end.is_empty() {
        key == start
    } else if end == b"\0" {
        start == b"\0" || key >= start
    } else {
        key >= start && key < end
    }
}

impl Store {
    pub(crate) async fn watch_head(&self) -> Result<(i64, i64), Error> {
        self.db
            .read(|tx| async move {
                let current = self.codec.rv_upper(tx.get_read_version().await?);
                match read_meta(&tx, &self.layout, Meta::CompactRev, true).await {
                    Err(Error::Fdb(error)) => Err(error),
                    result => Ok(result.map(|compact| (current, compact))),
                }
            })
            .await?
    }

    pub(crate) async fn watch_page(
        &self,
        start: i64,
        target: i64,
        filter: Option<(&[u8], &[u8])>,
    ) -> Result<WatchPage, Error> {
        self.db
            .read(|tx| async move {
                match self.read_watch_page(&tx, start, target, filter).await {
                    Err(Error::Fdb(error)) => Err(error),
                    result => Ok(result),
                }
            })
            .await?
    }

    async fn read_watch_page(
        &self,
        tx: &Transaction,
        start: i64,
        target: i64,
        filter: Option<(&[u8], &[u8])>,
    ) -> Result<WatchPage, Error> {
        let current = self.codec.rv_upper(tx.get_read_version().await?);
        let compact = read_meta(tx, &self.layout, Meta::CompactRev, true).await?;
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
        let point = filter
            .filter(|(_, end)| end.is_empty())
            .map(|(key, _)| c_bucket(key));
        let buckets = point.map_or(0..C_BUCKETS as i64, |bucket| bucket..bucket + 1);
        let scans = stream::iter(buckets)
            .map(|bucket| async move {
                let (begin, end) = self.layout.c_bucket_range(
                    bucket,
                    self.codec.versionstamp(start),
                    self.codec.versionstamp(target),
                );
                let batch = tx
                    .get_range(
                        &RangeOption {
                            limit: Some(BUCKET_PAGE),
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((begin.as_slice(), end.as_slice()))
                        },
                        1,
                        true,
                    )
                    .await?;
                let mut rows = Vec::with_capacity(batch.len());
                for row in batch.iter() {
                    let (stored_bucket, commit) = self.layout.unpack_c_key(row.key())?;
                    let change = CRecord::decode(row.value())?;
                    if stored_bucket != bucket || c_bucket(&change.key) != bucket {
                        return Err(Error::data_loss("C bucket mismatch", &change.key));
                    }
                    rows.push((commit, change));
                }
                let frontier = if batch.more() {
                    self.codec.from_commit(
                        rows.last()
                            .ok_or_else(|| Error::data_loss("empty C page with more", &[]))?
                            .0,
                    )
                } else {
                    target
                };
                Ok::<_, Error>((rows, frontier))
            })
            .buffered(SCAN_CONCURRENCY);
        let mut scans = std::pin::pin!(scans);
        let mut changes = Vec::new();
        while let Some((rows, frontier)) = scans.try_next().await? {
            page.revision = page.revision.min(frontier);
            changes.extend(rows);
        }
        changes.sort_unstable_by_key(|(commit, _)| *commit);
        let mut bytes = 0;
        let mut previous = None;
        for (commit, change) in changes {
            let revision = self.codec.from_commit(commit);
            if revision > page.revision {
                break;
            }
            if previous == Some(commit) {
                return Err(Error::data_loss(
                    "multiple changes in one revision",
                    &change.key,
                ));
            }
            previous = Some(commit);
            if filter.is_some_and(|(start, end)| !matches_key(&change.key, start, end)) {
                continue;
            }
            let event = self.read_watch_event(tx, commit, change).await?;
            bytes += event
                .kv
                .as_ref()
                .map_or(0, |kv| kv.key.len() + kv.value.len() + 64);
            bytes += event
                .prev_kv
                .as_ref()
                .map_or(0, |kv| kv.key.len() + kv.value.len() + 64);
            page.events.push(event);
            if bytes >= PAGE_BYTES {
                page.revision = revision;
                break;
            }
        }
        Ok(page)
    }

    async fn read_watch_event(
        &self,
        tx: &Transaction,
        commit: CommitVersion,
        change: CRecord,
    ) -> Result<Event, Error> {
        let revision = self.codec.from_commit(commit);
        let current = async {
            if change.op == OP_PUT {
                self.watch_value(tx, &change.key, commit).await
            } else {
                Ok(KeyValue {
                    key: change.key.clone(),
                    mod_revision: revision,
                    ..Default::default()
                })
            }
        };
        let previous = async {
            if change.prev_commit == CommitVersion::ZERO || change.prev_tombstone {
                if change.op == OP_DELETE {
                    return Err(Error::data_loss(
                        "DELETE without previous version",
                        &change.key,
                    ));
                }
                Ok(None)
            } else {
                if change.prev_commit >= commit {
                    return Err(Error::data_loss("invalid C predecessor", &change.key));
                }
                self.watch_value(tx, &change.key, change.prev_commit)
                    .await
                    .map(Some)
            }
        };
        let (kv, prev_kv) = futures::try_join!(current, previous)?;
        Ok(Event {
            r#type: if change.op == OP_PUT {
                EventType::Put
            } else {
                EventType::Delete
            } as i32,
            kv: Some(kv),
            prev_kv,
        })
    }

    async fn watch_value(
        &self,
        tx: &Transaction,
        key: &Bytes,
        commit: CommitVersion,
    ) -> Result<KeyValue, Error> {
        let raw = tx
            .get(&self.layout.pack_v_key(key, commit, 0), true)
            .await?
            .ok_or_else(|| Error::data_loss("missing Watch V header", key))?;
        let header = VHeader::decode(&raw)?;
        let meta = header
            .view(commit, self.codec.from_commit(commit))
            .ok_or_else(|| Error::data_loss("Watch value is a tombstone", key))?;
        if meta.raw_len as usize > MAX_EVENT_BYTES / 2 - key.len() - 256 {
            return Err(Error::RequestTooLarge);
        }
        let value = read_value(
            tx,
            &self.layout,
            key,
            commit,
            meta.raw_len as usize,
            header.chunks as usize,
        )
        .await?;
        Ok(KeyValue {
            key: key.clone(),
            value,
            create_revision: meta.create_rev,
            mod_revision: meta.mod_rev,
            version: meta.version,
            lease: meta.lease,
        })
    }
}
