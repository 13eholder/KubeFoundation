use super::Mvcc;
use super::value::read_kv;
use super::write::{MvccTxn, Plan, Protocol};
use crate::Error;
use crate::command::{CasTxn, Compare, Mutation, TxnOutcome};
use crate::fdb::TxBudget;
use crate::layout::{LatestRecord, LeaseRecord};
use crate::metrics::TxOp;

impl Mvcc {
    pub(crate) async fn cas_txn_committed(&self, cas: CasTxn) -> Result<(TxnOutcome, bool), Error> {
        let committed = self
            .write(
                TxOp::TxnCas,
                Protocol::AtMostOnce {
                    needs_versionstamp: true,
                    notify_committed: true,
                },
                TxBudget::SinglePoint,
                &cas,
                |mvcc, cas, txn| Box::pin(mvcc.prepare_cas(txn, cas)),
            )
            .await?;
        let mut outcome = committed.value;
        let did_commit = committed.revision.is_some();
        if let Some(revision) = committed.revision {
            outcome.revision = revision;
        }
        Ok((outcome, did_commit))
    }

    pub(super) async fn prepare_cas(
        &self,
        txn: &mut MvccTxn<'_>,
        cas: &CasTxn,
    ) -> Result<Plan<TxnOutcome>, Error> {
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
            .map(LatestRecord::decode)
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
                outcome.kv =
                    Some(read_kv(tx, &self.cluster.layout, &cas.key, &visible, true).await?);
            }
            return Ok(Plan::Done(outcome));
        }

        txn.set_read_version(rv);
        match &cas.then {
            Mutation::Delete => {
                let Some(record) = live else {
                    return Ok(Plan::Done(outcome));
                };
                txn.delete(&cas.key, record)?;
                outcome.deleted = 1;
            }
            Mutation::Put { value, lease } => {
                if *lease != 0 {
                    let record = lease_raw.as_deref().map(LeaseRecord::decode).transpose()?;
                    if !matches!(record, Some(record) if !record.revoking) {
                        return Err(Error::LeaseNotFound);
                    }
                }
                txn.put(&cas.key, value, *lease, latest.as_ref())?;
            }
        }
        Ok(Plan::Commit(outcome))
    }
}

#[cfg(all(test, feature = "fdb-tests"))]
impl Mvcc {
    pub(crate) async fn cas_txn(&self, cas: CasTxn) -> Result<TxnOutcome, Error> {
        let (outcome, _) = self.cas_txn_committed(cas).await?;
        Ok(outcome)
    }
}
