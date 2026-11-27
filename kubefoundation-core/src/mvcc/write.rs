use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::time::Instant;

use super::Mvcc;
use super::counter::counter_add;
use crate::Error;
use crate::command::{
    BATCH_OVERHEAD_BYTES, Event, EventType, KV_OVERHEAD_BYTES, KeyValue, PrevValueRef, event_bytes,
};
use crate::commit::{CommitBatch, CommitGuard, CommitTracker, PendingEvent};
use crate::fdb::{CommitHook, MutationType, StampedWrite, Tx, TxBudget, WritePolicy, WriteStep};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LatestRecord, Layout, OP_DELETE, OP_PUT, ValueHeader, change_bucket,
};
use crate::metrics::{TxOp, record_revision_current};
use crate::rev::{CommitVersion, RevisionCodec};

struct DraftEvent {
    event: Event,
    create_self: bool,
    prev_rev: Option<i64>,
}

struct PreparedWrite<T> {
    value: T,
    drafts: Vec<DraftEvent>,
    prev_bytes: usize,
    raw_min_rev: Option<i64>,
}

struct EventCommitHook<'a> {
    tracker: &'a Arc<CommitTracker>,
    guard: Option<CommitGuard>,
}

impl<T> CommitHook<PreparedWrite<T>> for EventCommitHook<'_> {
    fn on_before_commit(&mut self, prepared: &PreparedWrite<T>) {
        if let Some(raw_min_rev) = prepared.raw_min_rev {
            self.guard = Some(self.tracker.register_inflight(raw_min_rev));
        }
    }

    fn on_not_committed(&mut self) {
        if let Some(guard) = self.guard.take() {
            guard.release();
        }
    }
}

fn finalize_events(rev: i64, drafts: Vec<DraftEvent>) -> (Vec<PendingEvent>, usize) {
    let mut events = Vec::with_capacity(drafts.len());
    let mut buf_bytes = BATCH_OVERHEAD_BYTES;
    for mut draft in drafts {
        draft.event.kv.mod_revision = rev;
        if draft.create_self {
            draft.event.kv.create_revision = rev;
        }
        buf_bytes = buf_bytes.saturating_add(event_bytes(&draft.event));
        let prev = draft.prev_rev.map(|value_revision| PrevValueRef {
            key: draft.event.kv.key.clone(),
            value_revision,
            required_at_revision: rev,
        });
        events.push(PendingEvent {
            event: draft.event,
            prev,
        });
    }
    (events, buf_bytes)
}

pub(crate) struct MvccTxn<'a> {
    tx: &'a Tx,
    layout: &'a Layout,
    codec: RevisionCodec,
    rv: Option<i64>,
    prev_bytes: usize,
    events: Vec<DraftEvent>,
}

impl<'a> MvccTxn<'a> {
    pub(crate) fn new(tx: &'a Tx, layout: &'a Layout, codec: RevisionCodec) -> Self {
        Self {
            tx,
            layout,
            codec,
            rv: None,
            prev_bytes: 0,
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

    #[cfg(all(test, feature = "fdb-tests"))]
    pub(super) fn put(
        &mut self,
        key: &Bytes,
        value: &Bytes,
        lease: i64,
        old: Option<&LatestRecord>,
    ) -> Result<(), Error> {
        self.put_with_prev(key, value, lease, old, None)
    }

    pub(super) fn put_with_prev(
        &mut self,
        key: &Bytes,
        value: &Bytes,
        lease: i64,
        old: Option<&LatestRecord>,
        prev_kv: Option<KeyValue>,
    ) -> Result<(), Error> {
        let create = old.is_none_or(LatestRecord::is_tombstone);
        let version = match old {
            Some(prev) if !prev.is_tombstone() => prev.header.version + 1,
            _ => 1,
        };
        let create_rev = match old {
            Some(prev) if !prev.is_tombstone() => {
                if prev.header.create_self {
                    self.codec.to_revision(prev.mod_commit)
                } else {
                    prev.header.create_rev
                }
            }
            _ => 0,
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
            key: key.clone(),
        };
        self.write_records(key, &record, &change)?;

        let old_lease = old
            .filter(|prev| !prev.is_tombstone())
            .map_or(0, |prev| prev.header.lease);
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
        let prev_live = old.filter(|prev| !prev.is_tombstone());
        let prev_rev = if prev_kv.is_some() {
            None
        } else {
            prev_live.map(|prev| self.codec.to_revision(prev.mod_commit))
        };
        if prev_kv.is_none()
            && let Some(prev) = prev_live
        {
            self.prev_bytes = self.prev_bytes.saturating_add(
                key.len()
                    .saturating_add(prev.header.raw_len as usize)
                    .saturating_add(KV_OVERHEAD_BYTES),
            );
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
            prev_rev,
        });
        Ok(())
    }

    pub(super) fn delete(&mut self, key: &Bytes, old: &LatestRecord) -> Result<(), Error> {
        self.delete_with_prev(key, old, None)
    }

    pub(super) fn delete_with_prev(
        &mut self,
        key: &Bytes,
        old: &LatestRecord,
        prev_kv: Option<KeyValue>,
    ) -> Result<(), Error> {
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
            key: key.clone(),
        };
        self.write_records(key, &record, &change)?;
        if old.header.lease != 0 {
            self.detach(old.header.lease, key);
        }
        counter_add(self.tx, self.layout, key, -1);
        let prev_rev = if prev_kv.is_some() {
            None
        } else {
            self.prev_bytes = self.prev_bytes.saturating_add(
                key.len()
                    .saturating_add(old.header.raw_len as usize)
                    .saturating_add(KV_OVERHEAD_BYTES),
            );
            Some(self.codec.to_revision(old.mod_commit))
        };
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
                prev_kv,
            },
            create_self: false,
            prev_rev,
        });
        Ok(())
    }

    pub(super) fn attach(&self, lease: i64, key: &[u8]) {
        self.tx.set(
            &self
                .layout
                .pack_lease_attachment_key(self.codec.versionstamp(lease), key),
            &[],
        );
    }

    pub(super) fn detach(&self, lease: i64, key: &[u8]) {
        self.tx.clear(
            &self
                .layout
                .pack_lease_attachment_key(self.codec.versionstamp(lease), key),
        );
    }

    fn write_records(
        &self,
        key: &[u8],
        record: &LatestRecord,
        change: &ChangeRecord,
    ) -> Result<(), Error> {
        let seq = self.next_event_seq()?;
        let latest_key = self.layout.pack_latest_key(key);
        self.tx.atomic_op(
            &latest_key,
            &record.encode_versionstamped(),
            MutationType::SetVersionstampedValue,
        );
        let change_key = self
            .layout
            .pack_change_versionstamped_key(change_bucket(key), seq);
        self.tx.atomic_op(
            &change_key,
            &change.encode(),
            MutationType::SetVersionstampedKey,
        );
        Ok(())
    }

    fn write_chunks(&self, key: &[u8], value: &[u8], header: &ValueHeader) {
        let param = self.layout.pack_value_versionstamped_key(key, 0);
        self.tx
            .atomic_op(&param, &header.encode(), MutationType::SetVersionstampedKey);
        for chunk in 0..value.len().div_ceil(CHUNK_SIZE) {
            let start = chunk * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(value.len());
            let param = self
                .layout
                .pack_value_versionstamped_key(key, chunk as i64 + 1);
            self.tx.atomic_op(
                &param,
                &value[start..end],
                MutationType::SetVersionstampedKey,
            );
        }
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
                                prev_bytes: 0,
                                raw_min_rev: None,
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
                                    prev_bytes: txn.prev_bytes,
                                    raw_min_rev,
                                }))
                            }
                        }
                    })
                },
            )
            .await?;

        match res {
            StampedWrite::Done(prepared) => Ok((prepared.value, None)),
            StampedWrite::Committed {
                value: prepared,
                commit,
            } => {
                let revision = if let Some(guard) = hook.guard.take() {
                    let rev = self.cluster.codec.to_revision(commit);
                    record_revision_current(rev);
                    let (events, buf_bytes) = finalize_events(rev, prepared.drafts);
                    guard.complete(
                        rev,
                        CommitBatch::new(
                            rev,
                            Instant::now(),
                            buf_bytes.saturating_add(prepared.prev_bytes),
                            events,
                        ),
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
