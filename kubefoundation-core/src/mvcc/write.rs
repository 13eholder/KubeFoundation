// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::time::Instant;

use super::Mvcc;
use super::cache::{CachedMeta, MvccCache};
use super::counter::{counter_add, estimate_counter_tx_bytes};
use crate::Error;
use crate::command::{
    BATCH_OVERHEAD_BYTES, CasTxn, Event, EventType, KeyValue, Mutation, event_bytes,
};
use crate::commit::{CommitBatch, CommitGuard, CommitTracker};
use crate::fdb::{
    CommitHook, FDB_MAX_TX_BYTES, MutationType, StampedWrite, Tx, TxBudget, TxOp, WritePolicy,
    WriteStep,
};
#[cfg(test)]
use crate::layout::encoded_key_len;
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LATEST_RECORD_LEN, LatestRecord, Layout, OP_DELETE, OP_PUT,
    STORAGE_KEY_OVERHEAD, VALUE_HEADER_LEN, ValueHeader, WRITE_BARRIER_SLOTS, check_key_len,
    storage_key_len_upper_bound,
};
use crate::metrics::record_revision_current;
use crate::rev::{CommitVersion, RevisionCodec};
use crate::util::fnv1a32;

pub(super) fn estimate_record_tx_bytes(key: &[u8], latest_key_len: usize) -> usize {
    Tx::cost_atomic_op(latest_key_len, LATEST_RECORD_LEN + 4)
        .saturating_add(Tx::cost_atomic_op(
            STORAGE_KEY_OVERHEAD,
            key.len().saturating_add(ChangeRecord::FIXED_BYTES),
        ))
        .saturating_add(Tx::cost_read_conflict(STORAGE_KEY_OVERHEAD))
        .saturating_add(estimate_counter_tx_bytes(key, latest_key_len))
}

fn estimate_put_tx_bytes_with_encoded(encoded_len: usize, key: &[u8], value_len: usize) -> usize {
    let ekey = storage_key_len_upper_bound(encoded_len);
    let chunks = value_len.div_ceil(CHUNK_SIZE).max(1);
    let value_ops = chunks
        .saturating_mul(Tx::cost_atomic_op(ekey, 0))
        .saturating_add(value_len)
        .saturating_add(VALUE_HEADER_LEN);
    let read_latest = Tx::cost_read_conflict(ekey);
    let lease_ops = Tx::cost_set(ekey, 0).saturating_add(Tx::cost_clear(ekey));
    value_ops
        .saturating_add(estimate_record_tx_bytes(key, ekey))
        .saturating_add(read_latest)
        .saturating_add(lease_ops)
        .saturating_add(4096)
}

#[cfg(test)]
pub(crate) fn estimate_put_tx_bytes(key: &[u8], value_len: usize) -> usize {
    estimate_put_tx_bytes_with_encoded(encoded_key_len(key), key, value_len)
}

pub(super) fn validate_cas(cas: &CasTxn) -> Result<(), Error> {
    if cas.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    let encoded_len = check_key_len(&cas.key)?;
    if let Mutation::Put { value, .. } = &cas.then
        && estimate_put_tx_bytes_with_encoded(encoded_len, &cas.key, value.len())
            > FDB_MAX_TX_BYTES as usize
    {
        return Err(Error::RequestTooLarge);
    }
    Ok(())
}

pub(super) struct DraftEvent {
    pub(super) event: Event,
    pub(super) create_self: bool,
    pub(super) chunks: u16,
}

struct PreparedWrite<T> {
    value: T,
    drafts: Vec<DraftEvent>,
    raw_min_rev: Option<i64>,
    barrier_slots: u64,
}

struct EventCommitHook<'a> {
    tracker: &'a Arc<CommitTracker>,
    guard: Option<CommitGuard>,
}

impl<T> CommitHook<PreparedWrite<T>> for EventCommitHook<'_> {
    fn on_before_commit(&mut self, prepared: &PreparedWrite<T>) {
        if let Some(raw_min_rev) = prepared.raw_min_rev {
            self.guard = Some(
                self.tracker
                    .register_inflight(raw_min_rev, prepared.barrier_slots),
            );
        }
    }

    fn on_not_committed(&mut self) {
        if let Some(guard) = self.guard.take() {
            guard.release();
        }
    }
}

pub(super) fn finalize_and_cache_events(
    cache: &MvccCache,
    commit: CommitVersion,
    rev: i64,
    drafts: Vec<DraftEvent>,
) -> (Vec<Event>, usize) {
    let mut events = Vec::with_capacity(drafts.len());
    let mut buf_bytes = BATCH_OVERHEAD_BYTES;
    for mut draft in drafts {
        let compact_key = Bytes::copy_from_slice(&draft.event.kv.key);
        draft.event.kv.key = compact_key.clone();
        if let Some(prev) = draft.event.prev_kv.as_mut() {
            prev.key = compact_key.clone();
        }
        draft.event.kv.mod_revision = rev;
        if draft.create_self {
            draft.event.kv.create_revision = rev;
        }
        match draft.event.kind {
            EventType::Put => {
                let compact_val = if draft.event.kv.value.is_empty() {
                    Bytes::new()
                } else {
                    Bytes::copy_from_slice(&draft.event.kv.value)
                };
                draft.event.kv.value = compact_val.clone();
                cache.record_put_compact(
                    compact_key,
                    commit,
                    CachedMeta {
                        create_rev: draft.event.kv.create_revision,
                        version: draft.event.kv.version,
                        lease: draft.event.kv.lease,
                    },
                    compact_val,
                    draft.chunks,
                );
            }
            EventType::Delete => {
                cache.record_delete(&compact_key, commit);
            }
        }
        buf_bytes = buf_bytes.saturating_add(event_bytes(&draft.event));
        events.push(draft.event);
    }
    (events, buf_bytes)
}

pub(crate) struct MvccTxn<'a> {
    tx: &'a Tx,
    layout: &'a Layout,
    codec: RevisionCodec,
    rv: Option<i64>,
    barrier_slots: u64,
    events: Vec<DraftEvent>,
}

impl<'a> MvccTxn<'a> {
    pub(crate) fn new(tx: &'a Tx, layout: &'a Layout, codec: RevisionCodec) -> Self {
        Self {
            tx,
            layout,
            codec,
            rv: None,
            barrier_slots: 0,
            events: Vec::new(),
        }
    }

    pub(super) fn tx(&self) -> &Tx {
        self.tx
    }

    pub(super) fn set_read_version(&mut self, rv: i64) {
        self.rv = Some(rv);
    }

    fn next_event_seq(&self) -> Result<u16, Error> {
        u16::try_from(self.events.len())
            .map_err(|_| Error::Invalid("too many events in one transaction"))
    }

    pub(super) fn put(
        &mut self,
        key: &Bytes,
        value: &Bytes,
        lease: i64,
        old: Option<&LatestRecord>,
        prev_kv: Option<KeyValue>,
    ) -> Result<(), Error> {
        debug_assert!(!key.is_empty() && check_key_len(key).is_ok());
        let prev_live = old.filter(|prev| !prev.is_tombstone());
        if prev_kv.is_some() != prev_live.is_some() {
            return Err(Error::Internal(
                "put prev_kv mismatch with old state".into(),
            ));
        }
        let create = prev_live.is_none();
        let (version, create_rev, old_lease) = match prev_live {
            Some(prev) => (
                prev.header.version + 1,
                if prev.header.create_self {
                    self.codec.to_revision(prev.mod_commit)
                } else {
                    prev.header.create_rev
                },
                prev.header.lease,
            ),
            None => (1, 0, 0),
        };
        let chunks = u16::try_from(value.len().div_ceil(CHUNK_SIZE))
            .map_err(|_| Error::Invalid("value exceeds maximum chunk count"))?;
        let raw_len = u32::try_from(value.len())
            .map_err(|_| Error::Invalid("value exceeds maximum length"))?;
        let header = ValueHeader {
            chunks,
            raw_len,
            create_self: create,
            create_rev,
            version,
            lease,
        };
        self.write_chunks(key, value, &header);

        let record = LatestRecord {
            mod_commit: CommitVersion::PLACEHOLDER,
            header,
        };
        let change = ChangeRecord {
            op: OP_PUT,
            prev_tombstone: old.is_some_and(LatestRecord::is_tombstone),
            prev_commit: old
                .map(|prev| prev.mod_commit)
                .unwrap_or(CommitVersion::ZERO),
            value_len: raw_len,
            prev_value_len: prev_live.map_or(0, |prev| prev.header.raw_len),
            key: key.clone(),
        };
        self.write_records(key, &record, &change)?;

        if old_lease != lease {
            if old_lease != 0 {
                self.detach(old_lease, key);
            }
            if lease != 0 {
                self.attach(lease, key);
            }
        }
        if create {
            counter_add(self.tx, self.layout, key, 1);
        }
        self.events.push(DraftEvent {
            event: Event {
                kind: EventType::Put,
                kv: KeyValue {
                    key: key.clone(),
                    create_revision: create_rev,
                    mod_revision: 0,
                    version,
                    value: value.clone(),
                    lease,
                },
                prev_kv,
            },
            create_self: create,
            chunks,
        });
        Ok(())
    }

    pub(super) fn delete(
        &mut self,
        key: &Bytes,
        old: &LatestRecord,
        prev_kv: KeyValue,
    ) -> Result<(), Error> {
        debug_assert!(!key.is_empty() && check_key_len(key).is_ok());
        if old.is_tombstone() {
            return Err(Error::Internal("delete requires live old record".into()));
        }
        let header = ValueHeader::tombstone();
        self.write_chunks(key, &[], &header);
        let record = LatestRecord {
            mod_commit: CommitVersion::PLACEHOLDER,
            header,
        };
        let change = ChangeRecord {
            op: OP_DELETE,
            prev_tombstone: false,
            prev_commit: old.mod_commit,
            value_len: 0,
            prev_value_len: old.header.raw_len,
            key: key.clone(),
        };
        self.write_records(key, &record, &change)?;
        if old.header.lease != 0 {
            self.detach(old.header.lease, key);
        }
        counter_add(self.tx, self.layout, key, -1);
        self.events.push(DraftEvent {
            event: Event {
                kind: EventType::Delete,
                kv: KeyValue {
                    key: key.clone(),
                    create_revision: 0,
                    mod_revision: 0,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                },
                prev_kv: Some(prev_kv),
            },
            create_self: false,
            chunks: 0,
        });
        Ok(())
    }

    pub(super) fn attach(&self, lease: i64, key: &[u8]) {
        self.tx.set(
            &self
                .layout
                .pack_lease_attachment_key(self.codec.to_commit(lease), key),
            &[],
        );
    }

    pub(super) fn detach(&self, lease: i64, key: &[u8]) {
        self.tx.clear(
            &self
                .layout
                .pack_lease_attachment_key(self.codec.to_commit(lease), key),
        );
    }

    fn write_records(
        &mut self,
        key: &[u8],
        record: &LatestRecord,
        change: &ChangeRecord,
    ) -> Result<(), Error> {
        let seq = self.next_event_seq()?;
        let slot = (fnv1a32(key) % u32::from(WRITE_BARRIER_SLOTS)) as u8;
        let bit = 1u64 << slot;
        if self.barrier_slots & bit == 0 {
            self.tx
                .add_read_conflict(&self.layout.pack_write_barrier_key(slot))?;
            self.barrier_slots |= bit;
        }
        let latest_key = self.layout.pack_latest_key(key);
        self.tx.atomic_op(
            &latest_key,
            &record.encode_versionstamped(),
            MutationType::SetVersionstampedValue,
        );
        let change_key = self.layout.pack_change_versionstamped_key(seq);
        self.tx.atomic_op(
            &change_key,
            &change.encode(),
            MutationType::SetVersionstampedKey,
        );
        Ok(())
    }

    fn write_chunks(&self, key: &[u8], value: &[u8], header: &ValueHeader) {
        let first_end = value.len().min(CHUNK_SIZE);
        let chunk0 = header.encode_chunk0(&value[..first_end]);
        let param0 = self.layout.pack_value_versionstamped_key(key, 0);
        self.tx
            .atomic_op(&param0, &chunk0, MutationType::SetVersionstampedKey);
        for chunk in 1..value.len().div_ceil(CHUNK_SIZE) {
            let start = chunk * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(value.len());
            let param = self.layout.pack_value_versionstamped_key(key, chunk as i64);
            self.tx.atomic_op(
                &param,
                &value[start..end],
                MutationType::SetVersionstampedKey,
            );
        }
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl MvccTxn<'_> {
    pub(crate) fn barrier_slots(&self) -> u64 {
        self.barrier_slots
    }
}

impl Mvcc {
    #[cfg(all(test, feature = "fdb-tests"))]
    pub(crate) fn new_txn<'a>(&'a self, tx: &'a Tx) -> MvccTxn<'a> {
        MvccTxn::new(tx, &self.cluster.layout, self.cluster.codec)
    }

    pub(super) async fn write_events<C, T, P>(
        &self,
        op: TxOp,
        budget: TxBudget,
        ctx: &C,
        prepare: P,
    ) -> Result<(T, Option<i64>), Error>
    where
        C: Sync + ?Sized,
        P: for<'a, 'b> Fn(
                &'a Self,
                &'a C,
                &'b mut MvccTxn<'a>,
            ) -> BoxFuture<'b, Result<WriteStep<T>, Error>>
            + Sync,
    {
        let mut hook = EventCommitHook {
            tracker: &self.commit_tracker,
            guard: None,
        };
        let res = self
            .cluster
            .db
            .write_stamped_with_hook(
                op,
                WritePolicy::AtMostOnce,
                budget,
                &(self, ctx, &prepare),
                &mut hook,
                |tx, &(mvcc, user_ctx, prepare)| {
                    Box::pin(async move {
                        let mut txn = MvccTxn::new(tx, &mvcc.cluster.layout, mvcc.cluster.codec);
                        match prepare(mvcc, user_ctx, &mut txn).await? {
                            WriteStep::Done(value) => Ok(WriteStep::Done(PreparedWrite {
                                value,
                                drafts: Vec::new(),
                                raw_min_rev: None,
                                barrier_slots: 0,
                            })),
                            WriteStep::Commit(value) => {
                                let raw_min_rev = if !txn.events.is_empty() {
                                    let rv = txn.rv.expect("tracked event write must read version");
                                    Some(mvcc.cluster.codec.max_revision(rv) + 1)
                                } else {
                                    None
                                };
                                Ok(WriteStep::Commit(PreparedWrite {
                                    value,
                                    drafts: txn.events,
                                    raw_min_rev,
                                    barrier_slots: txn.barrier_slots,
                                }))
                            }
                        }
                    })
                },
            )
            .await?;

        match res {
            StampedWrite::Skipped(prepared) => Ok((prepared.value, None)),
            StampedWrite::Committed {
                value: prepared,
                commit,
            } => {
                let rev = self.cluster.codec.to_revision(commit);
                let (events, buf_bytes) =
                    finalize_and_cache_events(&self.cache, commit, rev, prepared.drafts);
                let revision = if let Some(guard) = hook.guard.take() {
                    record_revision_current(rev);
                    guard.complete(
                        rev,
                        CommitBatch::new(rev, Instant::now(), buf_bytes, events),
                    );
                    Some(rev)
                } else {
                    None
                };
                Ok((prepared.value, revision))
            }
        }
    }
}
