use bytes::Bytes;

use super::counter::counter_add;
use super::value::read_kv;
use super::{ReceiptWitness, Store};
use crate::Error;
use crate::command::{CasTxn, Compare, Mutation, TxnOutcome};
use crate::fdb::{MutationType, Tx, WitnessPlan, WitnessStep};
use crate::layout::{
    CHUNK_SIZE, ChangeRecord, LatestRecord, OP_DELETE, OP_PUT, ValueHeader, change_bucket,
};
use crate::metrics::{RecoveryKind, TxOp, record_revision_current};
use crate::rev::CommitVersion;

impl Store {
    pub(crate) async fn cas_txn(&self, txn: CasTxn) -> Result<TxnOutcome, Error> {
        let guard = self.receipt_seq.acquire();
        let witness = ReceiptWitness::new(self, RecoveryKind::Cas, guard.seq());
        let mut writer = self.cluster.db.write_tx(TxOp::TxnCas)?;
        loop {
            let res = match self.prepare_cas(writer.tx(), &txn, &witness).await {
                Ok((result, true)) => Ok(WitnessPlan::Commit(result)),
                Ok((result, false)) => Ok(WitnessPlan::Done(result)),
                Err(error) => Err(error),
            };
            match writer.step_witnessed(&witness, res).await? {
                WitnessStep::Done(result) => return Ok(result),
                WitnessStep::Committed(mut result, commit) => {
                    result.revision = self.cluster.codec.to_revision(commit);
                    record_revision_current(result.revision);
                    self.notify_changes();
                    return Ok(result);
                }
                WitnessStep::Retry => {}
            }
        }
    }

    pub(super) async fn prepare_cas(
        &self,
        tx: &Tx,
        txn: &CasTxn,
        receipt: &ReceiptWitness<'_>,
    ) -> Result<(TxnOutcome, bool), Error> {
        let (rv, (), latest_raw) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
            async {
                tx.get(&self.cluster.layout.pack_latest_key(&txn.key), false)
                    .await
                    .map_err(Error::from)
            },
        )?;
        let latest = latest_raw
            .as_deref()
            .map(LatestRecord::decode)
            .transpose()?;
        let live = latest.as_ref().filter(|record| !record.is_tombstone());
        let matched = match txn.compare {
            Compare::Mod(expected) => {
                live.map_or(0, |record| {
                    self.cluster.codec.to_revision(record.mod_commit)
                }) == expected
            }
            Compare::Version(expected) => {
                live.map_or(0, |record| record.header.version) == expected
            }
        };
        let mut outcome = TxnOutcome {
            succeeded: matched,
            revision: self.cluster.codec.max_revision(rv),
            deleted: 0,
            kv: None,
        };

        if !matched {
            if txn.get_on_failure
                && let Some(record) = live
            {
                let mod_rev = self.cluster.codec.to_revision(record.mod_commit);
                let visible = record
                    .view(mod_rev)
                    .ok_or_else(|| Error::data_loss("live record without view", &txn.key))?;
                outcome.kv =
                    Some(read_kv(tx, &self.cluster.layout, &txn.key, &visible, true).await?);
            }
            return Ok((outcome, false));
        }

        match &txn.then {
            Mutation::Delete => {
                let Some(record) = live else {
                    return Ok((outcome, false));
                };
                receipt.prepare(tx)?;
                self.write_delete(tx, &txn.key, record)?;
                outcome.deleted = 1;
            }
            Mutation::Put { value, lease } => {
                self.check_lease(tx, *lease).await?;
                receipt.prepare(tx)?;
                self.write_put(tx, &txn.key, value, *lease, latest.as_ref())?;
            }
        }
        Ok((outcome, true))
    }

    fn write_put(
        &self,
        tx: &Tx,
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
                    self.cluster.codec.to_revision(prev.mod_commit)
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

        self.write_chunks(tx, key, value, &header);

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

        self.write_records(tx, key, &record, &change)?;
        let old_lease = old
            .filter(|prev| !prev.is_tombstone())
            .map_or(0, |prev| prev.header.lease);
        if old_lease != lease {
            if old_lease != 0 {
                tx.clear(
                    &self
                        .cluster
                        .layout
                        .pack_lease_attachment_key(self.cluster.codec.versionstamp(old_lease), key),
                );
            }
            if lease != 0 {
                tx.set(
                    &self
                        .cluster
                        .layout
                        .pack_lease_attachment_key(self.cluster.codec.versionstamp(lease), key),
                    &[],
                );
            }
        }
        if create {
            counter_add(tx, &self.cluster.layout, key, 1)?;
        }
        Ok(())
    }

    pub(super) fn write_delete(
        &self,
        tx: &Tx,
        key: &Bytes,
        old: &LatestRecord,
    ) -> Result<(), Error> {
        let header = ValueHeader::tombstone();
        self.write_chunks(tx, key, &[], &header);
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
        self.write_records(tx, key, &record, &change)?;
        if old.header.lease != 0 {
            tx.clear(
                &self.cluster.layout.pack_lease_attachment_key(
                    self.cluster.codec.versionstamp(old.header.lease),
                    key,
                ),
            );
        }
        counter_add(tx, &self.cluster.layout, key, -1)
    }

    fn write_records(
        &self,
        tx: &Tx,
        key: &[u8],
        record: &LatestRecord,
        change: &ChangeRecord,
    ) -> Result<(), Error> {
        let latest_key = self.cluster.layout.pack_latest_key(key);
        tx.atomic_op(
            &latest_key,
            &record.encode_versionstamped(),
            MutationType::SetVersionstampedValue,
        );
        let change_key = self
            .cluster
            .layout
            .pack_change_versionstamped_key(change_bucket(key));
        tx.atomic_op(
            &change_key,
            &change.encode(),
            MutationType::SetVersionstampedKey,
        );
        Ok(())
    }

    fn write_chunks(&self, tx: &Tx, key: &[u8], value: &[u8], header: &ValueHeader) {
        let param = self.cluster.layout.pack_value_versionstamped_key(key, 0);
        tx.atomic_op(&param, &header.encode(), MutationType::SetVersionstampedKey);
        for chunk in 0..value.len().div_ceil(CHUNK_SIZE) {
            let start = chunk * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(value.len());
            let param = self
                .cluster
                .layout
                .pack_value_versionstamped_key(key, chunk as i64 + 1);
            tx.atomic_op(
                &param,
                &value[start..end],
                MutationType::SetVersionstampedKey,
            );
        }
    }
}
