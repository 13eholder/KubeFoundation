use std::collections::HashMap;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt, stream};
use tokio::time::Instant as TokioInstant;

use super::commit_status::CommitBatch;
use super::{Mvcc, read_meta};
use crate::Error;
use crate::command::{Event, EventType, KeyFilter, KeyValue, event_bytes};
use crate::fdb::{
    RangeOption, StreamingMode, Tx, TxBudget, WritePolicy, WriteStep, run_at, timeout_opt,
};
use crate::layout::{CHANGE_BUCKETS, ChangeRecord, Meta, OP_PUT, ValueHeader, change_bucket};
use crate::metrics::{TxOp, record_watch_cache_lookup};
use crate::rev::CommitVersion;
use crate::util::continue_key;

const WATCH_EVENT_CONCURRENCY: usize = 32;
const MAX_SYNC_TX_ROUNDS: usize = 16;
const MAX_SYNC_TX_DURATION: Duration = Duration::from_millis(2000);

#[derive(Clone, Copy)]
struct PageReadBudget {
    max_rounds: usize,
    duration: Option<Duration>,
}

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
    pub(crate) has_prev_kv: bool,
}

impl Mvcc {
    pub(crate) async fn current_revision(&self) -> Result<i64, Error> {
        self.cluster
            .db
            .read(TxOp::WatchHead, TxBudget::SinglePoint, |tx| async move {
                Ok(self
                    .cluster
                    .codec
                    .max_revision(tx.get_read_version().await?))
            })
            .await
    }

    pub(crate) async fn watch_create_snapshot(&self) -> Result<(i64, i64), Error> {
        let (current, compact) = self
            .cluster
            .db
            .read(TxOp::WatchHead, TxBudget::SinglePoint, |tx| async move {
                let (rv, compact) = futures::try_join!(
                    async { tx.get_read_version().await.map_err(Error::from) },
                    read_meta(&tx, &self.cluster.layout, Meta::CompactRevision, true),
                )?;
                Ok((self.cluster.codec.max_revision(rv), compact))
            })
            .await?;
        self.advance_compact_revision(compact);
        Ok((current, compact))
    }

    pub(crate) async fn conflict_barrier_revision(&self) -> Result<i64, Error> {
        let mut writer = self
            .cluster
            .db
            .write_tx(TxOp::WatchHead, TxBudget::SinglePoint)?;
        loop {
            let res = {
                let tx = writer.tx();
                run_at(writer.deadline(), async {
                    self.fence_leader(tx).await?;
                    let epoch_key = self.cluster.layout.pack_meta_key(Meta::LeaderEpoch);
                    tx.add_write_conflict(&epoch_key)?;
                    Ok(WriteStep::Commit(()))
                })
                .await
            };
            if let Some(((), _, cv)) = writer
                .step_with_tracked(WritePolicy::Idempotent, false, res, |_| {})
                .await?
            {
                if cv > 0 {
                    return Ok(self.cluster.codec.max_revision(cv));
                }
                return self.current_revision().await;
            }
        }
    }

    pub(crate) async fn resolve_watch_values(
        &self,
        missing: &[(Bytes, CommitVersion, i64)],
    ) -> Result<(i64, Vec<Option<KeyValue>>), Error> {
        if missing.is_empty() {
            let compact = self.compact_revision().await?;
            return Ok((compact, Vec::new()));
        }
        self.cluster
            .db
            .read(TxOp::WatchPage, TxBudget::Unbounded, |tx| async move {
                self.read_missing_watch_values(&tx, missing).await
            })
            .await
    }

    async fn read_missing_watch_values(
        &self,
        tx: &Tx,
        missing: &[(Bytes, CommitVersion, i64)],
    ) -> Result<(i64, Vec<Option<KeyValue>>), Error> {
        let (compact_res, values) = futures::join!(
            read_meta(tx, &self.cluster.layout, Meta::CompactRevision, true),
            async {
                stream::iter(0..missing.len())
                    .map(|idx| {
                        let (key, commit, _) = &missing[idx];
                        self.read_watch_value(tx, key, *commit)
                    })
                    .buffered(WATCH_EVENT_CONCURRENCY)
                    .collect::<Vec<_>>()
                    .await
            }
        );
        let compact = compact_res?;
        self.advance_compact_revision(compact);
        let mut out = Vec::with_capacity(values.len());
        for (res, (_, _, mod_rev)) in values.into_iter().zip(missing.iter()) {
            match res {
                Ok(kv) => out.push(Some(kv)),
                Err(Error::DataLoss(_)) if *mod_rev < compact => out.push(None),
                Err(err) => return Err(err),
            }
        }
        Ok((compact, out))
    }

    pub(crate) async fn change_page(
        &self,
        start: i64,
        target: i64,
        filter: Option<&KeyFilter>,
        need_prev_kv: bool,
        limit: WatchPageLimit,
    ) -> Result<WatchPage, Error> {
        self.cluster
            .db
            .read(TxOp::WatchPage, TxBudget::Unbounded, |tx| async move {
                self.read_watch_page_budgeted(
                    &tx,
                    start,
                    target,
                    filter,
                    need_prev_kv,
                    limit,
                    PageReadBudget {
                        max_rounds: 1,
                        duration: None,
                    },
                )
                .await
            })
            .await
    }

    pub(crate) async fn sync_change_page(
        &self,
        start: i64,
        target: i64,
        filter: &KeyFilter,
        need_prev_kv: bool,
        limit: WatchPageLimit,
    ) -> Result<WatchPage, Error> {
        self.cluster
            .db
            .read(TxOp::WatchPage, TxBudget::Unbounded, |tx| async move {
                self.read_watch_page_budgeted(
                    &tx,
                    start,
                    target,
                    Some(filter),
                    need_prev_kv,
                    limit,
                    PageReadBudget {
                        max_rounds: MAX_SYNC_TX_ROUNDS,
                        duration: Some(MAX_SYNC_TX_DURATION),
                    },
                )
                .await
            })
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_watch_page_budgeted(
        &self,
        tx: &Tx,
        start: i64,
        target: i64,
        filter: Option<&KeyFilter>,
        need_prev_kv: bool,
        limit: WatchPageLimit,
        scan_budget: PageReadBudget,
    ) -> Result<WatchPage, Error> {
        let cached_compact = self.cached_compact_revision();
        if start < cached_compact {
            return Ok(WatchPage {
                events: Vec::new(),
                revision: cached_compact - 1,
                compact_revision: cached_compact,
                has_prev_kv: need_prev_kv,
            });
        }
        let deadline = scan_budget.duration.map(|dur| TokioInstant::now() + dur);
        let Some(init_res) = timeout_opt(deadline, async {
            futures::try_join!(
                async { tx.get_read_version().await.map_err(Error::from) },
                read_meta(tx, &self.cluster.layout, Meta::CompactRevision, true),
            )
        })
        .await
        else {
            return Err(Error::Timeout);
        };
        let (rv, compact) = init_res?;
        self.advance_compact_revision(compact);
        if start < compact {
            return Ok(WatchPage {
                events: Vec::new(),
                revision: compact - 1,
                compact_revision: compact,
                has_prev_kv: need_prev_kv,
            });
        }

        let current = self.cluster.codec.max_revision(rv);
        let target = target.min(current);
        let mut page = WatchPage {
            events: Vec::new(),
            revision: target,
            compact_revision: compact,
            has_prev_kv: need_prev_kv,
        };
        if start > target {
            return Ok(page);
        }

        let point = filter.and_then(KeyFilter::point_key).map(change_bucket);
        let buckets: Vec<i64> = point
            .map_or(0..CHANGE_BUCKETS as i64, |bucket| bucket..bucket + 1)
            .collect();
        let mut bucket_frontiers = vec![start - 1; buckets.len()];
        let mut changes = Vec::new();
        let mut change_bytes = 0usize;
        let max_change_bytes = limit.page_bytes.saturating_mul(4).max(4 * 1024 * 1024);

        for round in 0..scan_budget.max_rounds.max(1) {
            let active: Vec<(usize, i64, i64)> = buckets
                .iter()
                .enumerate()
                .filter_map(|(idx, &bucket)| {
                    let next_start = bucket_frontiers[idx] + 1;
                    (next_start <= target).then_some((idx, bucket, next_start))
                })
                .collect();
            if active.is_empty() {
                break;
            }
            let scan_res = timeout_opt(deadline, async {
                stream::iter(active)
                    .map(|(idx, bucket, bucket_start)| async move {
                        let res = self
                            .read_bucket_page(tx, bucket, bucket_start, target, limit.bucket_page)
                            .await?;
                        Ok::<_, Error>((idx, res))
                    })
                    .buffered(CHANGE_BUCKETS as usize)
                    .try_collect::<Vec<_>>()
                    .await
            })
            .await;
            let Some(scan_res) = scan_res else {
                if round == 0 {
                    return Err(Error::Timeout);
                }
                break;
            };
            for (idx, (rows, frontier)) in scan_res? {
                bucket_frontiers[idx] = frontier;
                for (commit, seq, change) in rows {
                    if self.cluster.codec.to_revision(commit) > frontier {
                        continue;
                    }
                    if filter.is_none_or(|f| f.matches(&change.key)) {
                        change_bytes += change.key.len() + 64;
                        changes.push((commit, seq, change));
                    }
                }
            }
            let completed_frontier = bucket_frontiers.iter().copied().min().unwrap_or(target);
            if completed_frontier >= target
                || change_bytes >= max_change_bytes
                || changes.iter().any(|(commit, _, _)| {
                    self.cluster.codec.to_revision(*commit) <= completed_frontier
                })
            {
                break;
            }
        }

        let completed_frontier = bucket_frontiers.iter().copied().min().unwrap_or(target);
        page.revision = page.revision.min(completed_frontier);
        changes.sort_unstable_by_key(|(commit, seq, _)| (*commit, *seq));

        let matched: Vec<(CommitVersion, ChangeRecord)> = changes
            .into_iter()
            .take_while(|(commit, _, _)| self.cluster.codec.to_revision(*commit) <= page.revision)
            .map(|(commit, _, change)| (commit, change))
            .collect();

        let mut idx = 0;
        let mut bytes = 0;
        let mut cutoff_rev = None;
        while idx < matched.len() {
            let batch_end = if let Some(cutoff) = cutoff_rev {
                let mut end = idx;
                while end < matched.len()
                    && end - idx < WATCH_EVENT_CONCURRENCY
                    && self.cluster.codec.to_revision(matched[end].0) == cutoff
                {
                    end += 1;
                }
                if end == idx {
                    break;
                }
                end
            } else {
                (idx + WATCH_EVENT_CONCURRENCY).min(matched.len())
            };
            let batch_res = timeout_opt(deadline, async {
                stream::iter(idx..batch_end)
                    .map(|i| {
                        let (commit, change) = &matched[i];
                        self.read_watch_event(tx, *commit, change, need_prev_kv)
                    })
                    .buffered(WATCH_EVENT_CONCURRENCY)
                    .try_collect::<Vec<_>>()
                    .await
            })
            .await;
            let Some(batch_res) = batch_res else {
                if let Some(last_rev) = page.events.last().map(|ev| ev.kv.mod_revision) {
                    let remaining_same_rev = idx < matched.len()
                        && self.cluster.codec.to_revision(matched[idx].0) == last_rev;
                    let trimmed_rev = if remaining_same_rev {
                        while page
                            .events
                            .last()
                            .is_some_and(|ev| ev.kv.mod_revision == last_rev)
                        {
                            page.events.pop();
                        }
                        last_rev - 1
                    } else {
                        last_rev
                    };
                    if trimmed_rev < start {
                        return Err(Error::Timeout);
                    }
                    page.revision = trimmed_rev;
                    return Ok(page);
                }
                let first_matched_rev = self.cluster.codec.to_revision(matched[0].0);
                if first_matched_rev > start {
                    page.revision = first_matched_rev - 1;
                    return Ok(page);
                }
                return Err(Error::Timeout);
            };
            let batch = batch_res?;
            idx = batch_end;
            let mut stop = false;
            for event in batch {
                let revision = event.kv.mod_revision;
                if let Some(cutoff) = cutoff_rev
                    && revision > cutoff
                {
                    stop = true;
                    break;
                }
                bytes += event_bytes(&event);
                page.events.push(event);
                if cutoff_rev.is_none() && bytes >= limit.page_bytes {
                    cutoff_rev = Some(revision);
                }
            }
            if stop {
                break;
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
        change: &ChangeRecord,
        need_prev_kv: bool,
    ) -> Result<Event, Error> {
        let revision = self.cluster.codec.to_revision(commit);
        let current = async {
            if change.op == OP_PUT {
                if let Some(kv) = self.value_cache.get(&change.key, commit) {
                    record_watch_cache_lookup(true);
                    Ok(kv)
                } else {
                    record_watch_cache_lookup(false);
                    self.read_watch_value(tx, &change.key, commit).await
                }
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
            if !need_prev_kv || change.prev_commit == CommitVersion::ZERO || change.prev_tombstone {
                Ok(None)
            } else if let Some(kv) = self.value_cache.get(&change.key, change.prev_commit) {
                record_watch_cache_lookup(true);
                Ok(Some(kv))
            } else {
                record_watch_cache_lookup(false);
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
        let (mut cursor, stop) = self.cluster.layout.value_version_range(key, commit);
        let mut header_meta = None;
        let mut buffer = BytesMut::new();
        let mut expected_chunk = 1i64;
        let mut received_chunks = 0usize;

        loop {
            let batch = tx
                .get_range(
                    &RangeOption {
                        mode: StreamingMode::WantAll,
                        ..RangeOption::from((cursor.as_slice(), stop.as_slice()))
                    },
                    1,
                    true,
                )
                .await?;
            if batch.is_empty() {
                break;
            }
            for row in batch.iter() {
                let (_, _, chunk) = self.cluster.layout.unpack_value_key(row.key())?;
                match header_meta {
                    None => {
                        if chunk != 0 {
                            return Err(Error::data_loss("missing watch value header", key));
                        }
                        let header = ValueHeader::decode(row.value())?;
                        let meta = header
                            .view(commit, self.cluster.codec.to_revision(commit))
                            .ok_or_else(|| {
                                Error::data_loss("unexpected tombstone in watch value", key)
                            })?;
                        if meta.chunks > 0 {
                            buffer.reserve(meta.raw_len as usize);
                        }
                        header_meta = Some(meta);
                    }
                    Some(meta) => {
                        if received_chunks >= meta.chunks as usize || chunk != expected_chunk {
                            return Err(Error::data_loss("unexpected value chunk", key));
                        }
                        buffer.extend_from_slice(row.value());
                        expected_chunk += 1;
                        received_chunks += 1;
                    }
                }
            }
            let meta = header_meta.expect("nonempty batch initialized header meta");
            if received_chunks >= meta.chunks as usize || !batch.more() {
                break;
            }
            cursor = continue_key(batch.last().expect("nonempty value batch").key()).to_vec();
        }

        let meta =
            header_meta.ok_or_else(|| Error::data_loss("missing watch value header", key))?;
        if received_chunks != meta.chunks as usize {
            return Err(Error::data_loss("missing value chunk", key));
        }
        if buffer.len() != meta.raw_len as usize {
            return Err(Error::data_loss("invalid chunk length", key));
        }

        Ok(KeyValue {
            key: key.clone(),
            value: buffer.freeze(),
            create_revision: meta.create_rev,
            mod_revision: meta.mod_rev,
            version: meta.version,
            lease: meta.lease,
        })
    }
}

impl Mvcc {
    pub(crate) async fn hydrate_commit_batches(
        &self,
        batches: &mut [CommitBatch],
        need_prev_kv: bool,
    ) -> Result<i64, Error> {
        let mut slice_latest: HashMap<Bytes, (CommitVersion, Option<KeyValue>)> = HashMap::new();
        let mut missing_locs: Vec<(usize, usize)> = Vec::new();
        let mut missing_keys: Vec<(Bytes, CommitVersion, i64)> = Vec::new();

        for (batch_idx, batch) in batches.iter_mut().enumerate() {
            let rev = batch.revision;
            for (ev_idx, (event, prev_commit)) in batch.events.iter_mut().enumerate() {
                event.kv.mod_revision = rev;
                if event.kind == EventType::Put && event.kv.create_revision == 0 {
                    event.kv.create_revision = rev;
                }
                if need_prev_kv && *prev_commit != CommitVersion::ZERO {
                    if let Some((cached_commit, cached_val)) = slice_latest.get(&event.kv.key)
                        && *cached_commit == *prev_commit
                    {
                        record_watch_cache_lookup(true);
                        event.prev_kv = cached_val.clone();
                    } else if let Some(kv) = self.value_cache.get(&event.kv.key, *prev_commit) {
                        record_watch_cache_lookup(true);
                        event.prev_kv = Some(kv);
                    } else {
                        record_watch_cache_lookup(false);
                        missing_locs.push((batch_idx, ev_idx));
                        missing_keys.push((event.kv.key.clone(), *prev_commit, rev));
                    }
                }
                let next_val = (event.kind == EventType::Put).then(|| event.kv.clone());
                slice_latest.insert(event.kv.key.clone(), (batch.commit, next_val));
            }
        }

        let compact = if !missing_keys.is_empty() {
            let (compact, resolved) = self.resolve_watch_values(&missing_keys).await?;
            for ((batch_idx, ev_idx), prev_kv) in missing_locs.into_iter().zip(resolved) {
                batches[batch_idx].events[ev_idx].0.prev_kv = prev_kv;
            }
            compact
        } else {
            self.cached_compact_revision()
        };

        for batch in batches.iter() {
            for (event, _) in &batch.events {
                match event.kind {
                    EventType::Put => {
                        self.value_cache.insert(
                            event.kv.key.clone(),
                            batch.commit,
                            event.kv.clone(),
                        );
                    }
                    EventType::Delete => self.value_cache.remove(&event.kv.key),
                }
            }
        }
        Ok(compact)
    }

    pub(crate) fn update_cache_from_page(&self, page: &WatchPage) {
        for event in &page.events {
            match event.kind {
                EventType::Put => {
                    let commit = self.cluster.codec.versionstamp(event.kv.mod_revision);
                    self.value_cache
                        .insert(event.kv.key.clone(), commit, event.kv.clone());
                }
                EventType::Delete => self.value_cache.remove(&event.kv.key),
            }
        }
    }
}
