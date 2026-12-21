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
use crate::command::{CasTxn, Event, EventType, KeyValue, Mutation};
use crate::commit::{CommitBatch, CommitGuard, CommitTracker, EventBytes};
use crate::config::MAX_MAX_REQUEST_BYTES;
use crate::fdb::{
    CommitHook, MutationType, StampedWrite, Tx, TxBudget, TxOp, WritePolicy, WriteStep,
};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LATEST_RECORD_LEN, LatestRecord, Layout, OP_DELETE, OP_PUT,
    STORAGE_KEY_OVERHEAD, ValueHeader, WRITE_BARRIER_SLOTS, check_key_len,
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

pub(super) fn validate_cas(cas: &CasTxn) -> Result<(), Error> {
    if cas.key.is_empty() {
        return Err(Error::Invalid("key is not provided"));
    }
    check_key_len(&cas.key)?;
    if let Mutation::Put { value, .. } = &cas.then
        && value.len() > MAX_MAX_REQUEST_BYTES
    {
        return Err(Error::RequestTooLarge);
    }
    Ok(())
}

pub(super) struct PreviousValue {
    pub(super) commit: CommitVersion,
    pub(super) kv: KeyValue,
}

struct PreparedWrite<T> {
    value: T,
    events: Vec<Event>,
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
    events: &mut [Event],
) -> EventBytes {
    let mut bytes = EventBytes::default();
    for event in events {
        let compact_key = Bytes::copy_from_slice(&event.kv.key);
        event.kv.key = compact_key.clone();
        if let Some(prev) = event.prev_kv.as_mut() {
            prev.key = compact_key.clone();
        }
        event.kv.mod_revision = rev;
        if event.kv.version == 1 {
            event.kv.create_revision = rev;
        }
        match event.kind {
            EventType::Put => {
                let compact_val = if event.kv.value.is_empty() {
                    Bytes::new()
                } else {
                    Bytes::copy_from_slice(&event.kv.value)
                };
                event.kv.value = compact_val.clone();
                cache.record_put_compact(
                    compact_key,
                    commit,
                    CachedMeta {
                        create_rev: event.kv.create_revision,
                        version: event.kv.version,
                        lease: event.kv.lease,
                    },
                    compact_val,
                );
            }
            EventType::Delete => {
                cache.record_delete(&compact_key, commit);
            }
        }
        bytes.record(event);
    }
    bytes
}

/// Stages versionstamped MVCC mutations and tracks touched `WriteBarrier` slots for one write tx.
pub(crate) struct MvccTxn<'a> {
    tx: &'a Tx,
    layout: &'a Layout,
    codec: RevisionCodec,
    read_revision: Option<i64>,
    barrier_slots: u64,
    events: Vec<Event>,
}

impl<'a> MvccTxn<'a> {
    pub(crate) fn new(tx: &'a Tx, layout: &'a Layout, codec: RevisionCodec) -> Self {
        Self {
            tx,
            layout,
            codec,
            read_revision: None,
            barrier_slots: 0,
            events: Vec::new(),
        }
    }

    pub(super) fn tx(&self) -> &'a Tx {
        self.tx
    }

    pub(super) fn set_read_revision(&mut self, revision: i64) {
        self.read_revision = Some(revision);
    }

    fn next_event_seq(&self) -> Result<u16, Error> {
        u16::try_from(self.events.len())
            .map_err(|_| Error::Invalid("too many events in one transaction"))
    }

    pub(super) fn put(
        &mut self,
        key: &Bytes,
        latest_key: &[u8],
        value: &Bytes,
        lease: i64,
        previous: Option<PreviousValue>,
    ) -> Result<(), Error> {
        debug_assert!(!key.is_empty() && check_key_len(key).is_ok());
        let (version, create_rev, old_lease) = match previous.as_ref() {
            Some(prev) => (prev.kv.version + 1, prev.kv.create_revision, prev.kv.lease),
            None => (1, 0, 0),
        };
        let chunks = u16::try_from(value.len().div_ceil(CHUNK_SIZE))
            .map_err(|_| Error::Invalid("value exceeds maximum chunk count"))?;
        let raw_len = u32::try_from(value.len())
            .map_err(|_| Error::Invalid("value exceeds maximum length"))?;
        let header = ValueHeader {
            chunks,
            raw_len,
            create_rev,
            version,
            lease,
        };
        self.write_chunks(key, value, &header);

        self.write_records(
            latest_key,
            header,
            ChangeRecord {
                op: OP_PUT,
                prev_commit: previous
                    .as_ref()
                    .map_or(CommitVersion::ZERO, |prev| prev.commit),
                value_len: raw_len,
                prev_value_len: previous
                    .as_ref()
                    .map_or(0, |prev| prev.kv.value.len() as u32),
                key: key.clone(),
            },
        )?;

        if old_lease != lease {
            if old_lease != 0 {
                self.detach(old_lease, key);
            }
            if lease != 0 {
                self.attach(lease, key);
            }
        }
        if previous.is_none() {
            counter_add(self.tx, self.layout, key, 1);
        }
        self.events.push(Event {
            kind: EventType::Put,
            kv: KeyValue {
                key: key.clone(),
                create_revision: create_rev,
                mod_revision: 0,
                version,
                value: value.clone(),
                lease,
            },
            prev_kv: previous.map(|prev| prev.kv),
        });
        Ok(())
    }

    pub(super) fn delete(
        &mut self,
        latest_key: &[u8],
        previous: PreviousValue,
    ) -> Result<(), Error> {
        let key = &previous.kv.key;
        debug_assert!(!key.is_empty() && check_key_len(key).is_ok());
        let header = ValueHeader::tombstone();
        self.write_chunks(key, &[], &header);
        self.write_records(
            latest_key,
            header,
            ChangeRecord {
                op: OP_DELETE,
                prev_commit: previous.commit,
                value_len: 0,
                prev_value_len: previous.kv.value.len() as u32,
                key: key.clone(),
            },
        )?;
        counter_add(self.tx, self.layout, key, -1);
        self.events.push(Event {
            kind: EventType::Delete,
            kv: KeyValue {
                key: key.clone(),
                create_revision: 0,
                mod_revision: 0,
                version: 0,
                value: Bytes::new(),
                lease: 0,
            },
            prev_kv: Some(previous.kv),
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
        latest_key: &[u8],
        header: ValueHeader,
        change: ChangeRecord,
    ) -> Result<(), Error> {
        let seq = self.next_event_seq()?;
        if self.events.is_empty() {
            self.events.reserve_exact(1);
        }
        // Hash the key into one of 64 `WriteBarrier` slots and add a read conflict so Watch
        // unknown-commit recovery can fence this transaction with a targeted write conflict.
        let slot = (fnv1a32(&change.key) % u32::from(WRITE_BARRIER_SLOTS)) as u8;
        let bit = 1u64 << slot;
        if self.barrier_slots & bit == 0 {
            self.tx
                .add_read_conflict(&self.layout.pack_write_barrier_key(slot))?;
            self.barrier_slots |= bit;
        }
        self.tx.atomic_op(
            latest_key,
            &LatestRecord::encode_versionstamped(header),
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
        for chunk in 1..header.chunks {
            let start = usize::from(chunk) * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(value.len());
            let param = self.layout.pack_value_versionstamped_key(key, chunk);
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

    /// Runs an `AtMostOnce` versionstamped event write wired into [`CommitTracker`].
    ///
    /// On commit, finalizes events with the assigned revision, backfills [`MvccCache`], and
    /// notifies the commit bridge before returning so writes never wait on Watch fanout.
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
                                events: Vec::new(),
                                raw_min_rev: None,
                                barrier_slots: 0,
                            })),
                            WriteStep::Commit(value) => {
                                let raw_min_rev = if !txn.events.is_empty() {
                                    Some(
                                        txn.read_revision
                                            .expect("tracked event write must read version")
                                            + 1,
                                    )
                                } else {
                                    None
                                };
                                Ok(WriteStep::Commit(PreparedWrite {
                                    value,
                                    events: txn.events,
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
                value: mut prepared,
                commit,
            } => {
                let revision = if let Some(guard) = hook.guard.take() {
                    let rev = self.cluster.codec.to_revision(commit);
                    let bytes =
                        finalize_and_cache_events(&self.cache, commit, rev, &mut prepared.events);
                    record_revision_current(rev);
                    guard.complete(CommitBatch {
                        revision: rev,
                        committed_at: Instant::now(),
                        bytes,
                        events: prepared.events,
                    });
                    Some(rev)
                } else {
                    None
                };
                Ok((prepared.value, revision))
            }
        }
    }
}
