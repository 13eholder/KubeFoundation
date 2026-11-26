use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::time::Instant;

use super::Mvcc;
use super::commit_status::{CommitBatch, PendingEvent};
use super::counter::counter_add;
use crate::Error;
use crate::command::{Event, EventType, KV_OVERHEAD_BYTES, KeyValue};
use crate::fdb::{
    MutationType, StepOutcome, Tx, TxBudget, WritePolicy, WriteStep, WriteTx, run_at,
};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LatestRecord, Layout, OP_DELETE, OP_PUT, ValueHeader, change_bucket,
};
use crate::metrics::{TxOp, record_revision_current};
use crate::rev::{CommitVersion, RevisionCodec};

#[derive(Clone, Copy)]
pub(super) struct WriteSpec {
    pub(super) policy: WritePolicy,
    pub(super) fetch_versionstamp: bool,
    pub(super) notify_committed: bool,
}

impl WriteSpec {
    pub(super) const CAS: Self = Self {
        policy: WritePolicy::AtMostOnce,
        fetch_versionstamp: true,
        notify_committed: true,
    };

    pub(super) const LEASE_GRANT: Self = Self {
        policy: WritePolicy::AtMostOnce,
        fetch_versionstamp: true,
        notify_committed: false,
    };

    pub(super) const COMPACT: Self = Self {
        policy: WritePolicy::AtMostOnce,
        fetch_versionstamp: false,
        notify_committed: false,
    };

    pub(super) const fn idempotent(notify_committed: bool) -> Self {
        Self {
            policy: WritePolicy::Idempotent,
            fetch_versionstamp: false,
            notify_committed,
        }
    }
}

pub(super) struct Committed<T> {
    pub(super) value: T,
    pub(super) revision: Option<i64>,
}

pub(crate) struct MvccTxn<'a> {
    tx: &'a Tx,
    layout: &'a Layout,
    codec: RevisionCodec,
    rv: Option<i64>,
    prev_bytes: usize,
    events: Vec<PendingEvent>,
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

    pub(super) fn put(
        &mut self,
        key: &Bytes,
        value: &Bytes,
        lease: i64,
        old: Option<&LatestRecord>,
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
        let header = ValueHeader {
            chunks: value.len().div_ceil(CHUNK_SIZE) as u16,
            raw_len: value.len() as u32,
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
            counter_add(self.tx, self.layout, key, 1)?;
        }
        let prev_live = old.filter(|prev| !prev.is_tombstone());
        let prev_commit = prev_live.map_or(CommitVersion::ZERO, |prev| prev.mod_commit);
        let prev_rev = prev_live.map_or(0, |prev| self.codec.to_revision(prev.mod_commit));
        if let Some(prev) = prev_live {
            self.prev_bytes = self.prev_bytes.saturating_add(
                key.len()
                    .saturating_add(prev.header.raw_len as usize)
                    .saturating_add(KV_OVERHEAD_BYTES),
            );
        }
        self.events.push(PendingEvent {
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
                prev_kv: None,
            },
            prev_commit,
            prev_rev,
        });
        Ok(())
    }

    pub(super) fn delete(&mut self, key: &Bytes, old: &LatestRecord) -> Result<(), Error> {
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
        counter_add(self.tx, self.layout, key, -1)?;
        self.prev_bytes = self.prev_bytes.saturating_add(
            key.len()
                .saturating_add(old.header.raw_len as usize)
                .saturating_add(KV_OVERHEAD_BYTES),
        );
        let prev_rev = self.codec.to_revision(old.mod_commit);
        self.events.push(PendingEvent {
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
                prev_kv: None,
            },
            prev_commit: old.mod_commit,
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

    pub(super) async fn write<C, T, P>(
        &self,
        op: TxOp,
        spec: WriteSpec,
        budget: TxBudget,
        ctx: &C,
        prepare: P,
    ) -> Result<Committed<T>, Error>
    where
        C: Sync + ?Sized,
        P: for<'a, 'b> FnMut(
            &'a Self,
            &'a C,
            &'b mut MvccTxn<'a>,
        ) -> BoxFuture<'b, Result<WriteStep<T>, Error>>,
    {
        let writer = self.cluster.db.write_tx(op, budget)?;
        self.drive_write(writer, spec, ctx, prepare).await
    }

    async fn drive_write<C, T, P>(
        &self,
        mut writer: WriteTx<'_>,
        spec: WriteSpec,
        ctx: &C,
        mut prepare: P,
    ) -> Result<Committed<T>, Error>
    where
        C: Sync + ?Sized,
        P: for<'a, 'b> FnMut(
            &'a Self,
            &'a C,
            &'b mut MvccTxn<'a>,
        ) -> BoxFuture<'b, Result<WriteStep<T>, Error>>,
    {
        loop {
            let (res, fetch_vs, mut events, prev_bytes, mut guard) = {
                let mut txn = MvccTxn::new(writer.tx(), &self.cluster.layout, self.cluster.codec);
                let prepared = run_at(writer.deadline(), prepare(self, ctx, &mut txn)).await;
                match prepared {
                    Ok(WriteStep::Done(value)) => {
                        (Ok(WriteStep::Done(value)), false, Vec::new(), 0, None)
                    }
                    Ok(WriteStep::Commit(value)) => {
                        let mut events = txn.events;
                        let prev_bytes = txn.prev_bytes;
                        let guard = if spec.notify_committed && !events.is_empty() {
                            let rv = txn.rv.expect("tracked event write must read version");
                            let max_local = self.local_committed_max.load(Ordering::Acquire);
                            let raw_min_rev =
                                self.cluster.codec.max_revision(rv).max(max_local) + 1;
                            Some(self.commit_status.register_inflight(raw_min_rev))
                        } else {
                            events.clear();
                            None
                        };
                        let fetch_vs = spec.fetch_versionstamp || guard.is_some();
                        (
                            Ok(WriteStep::Commit(value)),
                            fetch_vs,
                            events,
                            prev_bytes,
                            guard,
                        )
                    }
                    Err(err) => (Err(err), false, Vec::new(), 0, None),
                }
            };
            match writer
                .step(spec.policy, fetch_vs, res, |in_commit| {
                    if let Some(guard) = &mut guard {
                        guard.set_in_commit(in_commit);
                    }
                })
                .await?
            {
                StepOutcome::Retry => {}
                StepOutcome::CommitUnknown => {
                    writer.timeout();
                    return Err(Error::Timeout);
                }
                StepOutcome::Committed { value, commit, .. } => {
                    let revision = commit.map(|cv| {
                        let rev = self.cluster.codec.to_revision(cv);
                        self.local_committed_max.fetch_max(rev, Ordering::Release);
                        record_revision_current(rev);
                        if let Some(guard) = guard.take() {
                            guard.complete(
                                rev,
                                CommitBatch::new(
                                    rev,
                                    Instant::now(),
                                    prev_bytes,
                                    std::mem::take(&mut events),
                                ),
                            );
                        }
                        rev
                    });
                    return Ok(Committed { value, revision });
                }
            }
        }
    }
}
