use std::sync::atomic::{AtomicU16, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;

use super::Mvcc;
use super::compact::CompactWitness;
use super::counter::counter_add;
use super::receipt::ReceiptWitness;
use crate::Error;
use crate::fdb::{MutationType, Tx, WitnessPlan, WitnessStep, WriteStep};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LatestRecord, Layout, OP_DELETE, OP_PUT, ValueHeader, change_bucket,
};
use crate::metrics::{RecoveryKind, TxOp, record_revision_current};
use crate::rev::{CommitVersion, RevisionCodec};

pub(super) enum Protocol {
    Witnessed {
        kind: RecoveryKind,
        notify_committed: bool,
    },
    CompactWitness {
        revision: i64,
    },
    Idempotent {
        notify_committed: bool,
    },
}

pub(super) enum Plan<T> {
    Done(T),
    Commit(T),
}

pub(super) struct Committed<T> {
    pub(super) value: T,
    pub(super) revision: Option<i64>,
}

pub(crate) struct MvccTxn<'a> {
    tx: &'a Tx,
    layout: &'a Layout,
    codec: RevisionCodec,
    event_seq: AtomicU16,
}

impl<'a> MvccTxn<'a> {
    pub(crate) fn new(tx: &'a Tx, layout: &'a Layout, codec: RevisionCodec) -> Self {
        Self {
            tx,
            layout,
            codec,
            event_seq: AtomicU16::new(0),
        }
    }

    pub(super) fn tx(&self) -> &Tx {
        self.tx
    }

    fn has_events(&self) -> bool {
        self.event_seq.load(Ordering::Relaxed) > 0
    }

    fn alloc_event_seq(&self) -> Result<u16, Error> {
        self.event_seq
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |seq| {
                seq.checked_add(1)
            })
            .map_err(|_| Error::Invalid("too many events in one transaction"))
    }

    pub(super) fn put(
        &self,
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
        Ok(())
    }

    pub(super) fn delete(&self, key: &Bytes, old: &LatestRecord) -> Result<(), Error> {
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
        counter_add(self.tx, self.layout, key, -1)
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
        let seq = self.alloc_event_seq()?;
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
        proto: Protocol,
        ctx: &C,
        mut prepare: P,
    ) -> Result<Committed<T>, Error>
    where
        C: Sync + ?Sized,
        P: for<'a> FnMut(&'a Self, &'a C, &'a MvccTxn<'a>) -> BoxFuture<'a, Result<Plan<T>, Error>>,
    {
        match proto {
            Protocol::Witnessed {
                kind,
                notify_committed,
            } => {
                let guard = self.receipt_seq.acquire();
                let witness = ReceiptWitness::new(self, kind, guard.seq());
                let mut writer = self.cluster.db.write_tx(op)?;
                loop {
                    let res = {
                        let txn =
                            MvccTxn::new(writer.tx(), &self.cluster.layout, self.cluster.codec);
                        match prepare(self, ctx, &txn).await {
                            Ok(Plan::Done(value)) => Ok(WitnessPlan::Done(value)),
                            Ok(Plan::Commit(value)) => witness
                                .prepare(txn.tx())
                                .map(|()| WitnessPlan::Commit(value)),
                            Err(err) => Err(err),
                        }
                    };
                    match writer.step_witnessed(&witness, res).await? {
                        WitnessStep::Done(value) => {
                            return Ok(Committed {
                                value,
                                revision: None,
                            });
                        }
                        WitnessStep::Committed(value, commit) => {
                            let revision = self.cluster.codec.to_revision(commit);
                            record_revision_current(revision);
                            if notify_committed {
                                self.advance_committed(revision);
                            }
                            return Ok(Committed {
                                value,
                                revision: Some(revision),
                            });
                        }
                        WitnessStep::Retry => {}
                    }
                }
            }
            Protocol::CompactWitness { revision } => {
                let witness = CompactWitness::new(self, revision);
                let mut writer = self.cluster.db.write_tx(op)?;
                loop {
                    let res = {
                        let txn =
                            MvccTxn::new(writer.tx(), &self.cluster.layout, self.cluster.codec);
                        match prepare(self, ctx, &txn).await {
                            Ok(Plan::Done(value)) => Ok(WitnessPlan::Done(value)),
                            Ok(Plan::Commit(value)) => Ok(WitnessPlan::Commit(value)),
                            Err(err) => Err(err),
                        }
                    };
                    match writer.step_witnessed(&witness, res).await? {
                        WitnessStep::Done(value) => {
                            return Ok(Committed {
                                value,
                                revision: None,
                            });
                        }
                        WitnessStep::Committed(value, ()) => {
                            return Ok(Committed {
                                value,
                                revision: None,
                            });
                        }
                        WitnessStep::Retry => {}
                    }
                }
            }
            Protocol::Idempotent { notify_committed } => {
                let mut writer = self.cluster.db.write_tx(op)?;
                loop {
                    let (res, fetch_vs) = {
                        let txn =
                            MvccTxn::new(writer.tx(), &self.cluster.layout, self.cluster.codec);
                        match prepare(self, ctx, &txn).await {
                            Ok(Plan::Done(value)) => (Ok(WriteStep::Done(value)), false),
                            Ok(Plan::Commit(value)) => (
                                Ok(WriteStep::Commit(value)),
                                notify_committed && txn.has_events(),
                            ),
                            Err(err) => (Err(err), false),
                        }
                    };
                    if let Some((value, commit)) = writer.step_idempotent(res, fetch_vs).await? {
                        let revision = commit.map(|cv| {
                            let rev = self.cluster.codec.to_revision(cv);
                            record_revision_current(rev);
                            if notify_committed {
                                self.advance_committed(rev);
                            }
                            rev
                        });
                        return Ok(Committed { value, revision });
                    }
                }
            }
        }
    }
}
