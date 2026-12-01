use super::Mvcc;
use super::value::read_kv;
use super::write::MvccTxn;
use crate::Error;
use crate::command::{CasTxn, Compare, KeyValue, Mutation, TxnOutcome};
use crate::fdb::{Tx, TxBudget, WriteStep};
use crate::layout::{LatestRecord, LeaseRecord};
use crate::metrics::TxOp;

impl Mvcc {
    pub(crate) async fn cas_txn(&self, cas: CasTxn) -> Result<TxnOutcome, Error> {
        let (mut outcome, revision) = self
            .write_events(TxOp::TxnCas, TxBudget::Op, &cas, |mvcc, cas, txn| {
                Box::pin(mvcc.prepare_cas(txn, cas))
            })
            .await?;
        if let Some(revision) = revision {
            outcome.revision = revision;
        }
        Ok(outcome)
    }

    pub(super) async fn prepare_cas(
        &self,
        txn: &mut MvccTxn<'_>,
        cas: &CasTxn,
    ) -> Result<WriteStep<TxnOutcome>, Error> {
        let tx = txn.tx();
        let lease_key = match &cas.then {
            Mutation::Put { lease, .. } if *lease > 0 => Some(
                self.cluster
                    .layout
                    .pack_lease_record_key(self.cluster.codec.versionstamp(*lease)),
            ),
            _ => None,
        };

        let (rv, (), latest_raw, lease_raw) = futures::try_join!(
            async { tx.get_read_version().await.map_err(Error::from) },
            self.fence_leader(tx),
            async {
                tx.get(&self.cluster.layout.pack_latest_key(&cas.key), false)
                    .await
                    .map_err(Error::from)
            },
            async {
                match lease_key.as_deref() {
                    Some(key) => tx.get(key, false).await.map_err(Error::from),
                    None => Ok(None),
                }
            },
        )?;

        let latest = latest_raw
            .as_deref()
            .map(|raw| LatestRecord::decode(raw, &cas.key))
            .transpose()?;
        let live = latest.as_ref().filter(|record| !record.is_tombstone());
        let matched = match cas.compare {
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
            if cas.get_on_failure
                && let Some(record) = live
            {
                let mod_rev = self.cluster.codec.to_revision(record.mod_commit);
                let visible = record
                    .view(mod_rev)
                    .ok_or_else(|| Error::data_loss("live record without view", &cas.key))?;
                outcome.kv = Some(
                    read_kv(
                        tx,
                        &self.cluster.layout,
                        &cas.key,
                        &visible,
                        record.inline_value.as_ref(),
                        true,
                    )
                    .await?,
                );
            }
            return Ok(WriteStep::Done(outcome));
        }

        txn.set_read_version(rv);
        match &cas.then {
            Mutation::Delete => {
                let Some(record) = live else {
                    return Ok(WriteStep::Done(outcome));
                };
                let prev_kv = self.read_prev_kv(txn.tx(), &cas.key, record).await?;
                txn.delete(&cas.key, record, prev_kv)?;
                outcome.deleted = 1;
            }
            Mutation::Put { value, lease } => {
                if *lease != 0 {
                    let lease_key = lease_key.as_deref().unwrap_or(&cas.key);
                    let record = lease_raw
                        .as_deref()
                        .map(|raw| LeaseRecord::decode(raw, lease_key))
                        .transpose()?;
                    if !matches!(record, Some(record) if !record.revoking) {
                        return Err(Error::LeaseNotFound);
                    }
                }
                let prev_kv = match live {
                    Some(record) => Some(self.read_prev_kv(txn.tx(), &cas.key, record).await?),
                    None => None,
                };
                txn.put(&cas.key, value, *lease, latest.as_ref(), prev_kv)?;
            }
        }
        Ok(WriteStep::Commit(outcome))
    }

    pub(super) async fn read_prev_kv(
        &self,
        tx: &Tx,
        key: &bytes::Bytes,
        record: &LatestRecord,
    ) -> Result<KeyValue, Error> {
        let mod_rev = self.cluster.codec.to_revision(record.mod_commit);
        let visible = record
            .view(mod_rev)
            .ok_or_else(|| Error::data_loss("live record without view", key))?;
        read_kv(
            tx,
            &self.cluster.layout,
            key,
            &visible,
            record.inline_value.as_ref(),
            true,
        )
        .await
    }
}
