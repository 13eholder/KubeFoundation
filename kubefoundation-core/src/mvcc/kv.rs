use std::future::Future;

use super::cache::CommitHint;
use super::value::{SpeculativeValue, kv_from_meta, read_value_speculative};
use super::write::MvccTxn;
use super::{Mvcc, PendingSpeculative, drive_with_speculative};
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
        let (rv, latest, mut outcome, prev_kv) = {
            let tx = txn.tx();
            let lease_key = match &cas.then {
                Mutation::Put { lease, .. } if *lease > 0 => Some(
                    self.cluster
                        .layout
                        .pack_lease_record_key(self.cluster.codec.to_commit(*lease)),
                ),
                _ => None,
            };
            let hint = if matches!(cas.compare, Compare::Mod(0) | Compare::Version(0)) {
                None
            } else {
                self.cache.speculative_hint(&cas.key)
            };
            let spec_slot = std::pin::pin!(hint.map(|h| {
                read_value_speculative(tx, &self.cluster.layout, &cas.key, h.commit, h.chunks)
            }));
            let ((rv, (), latest_raw, lease_raw), speculative) = drive_with_speculative(
                async {
                    futures::try_join!(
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
                    )
                },
                hint,
                spec_slot,
            )
            .await?;

            let latest = latest_raw
                .as_deref()
                .map(|raw| LatestRecord::decode(raw, &cas.key))
                .transpose()?;
            let current = self.cluster.codec.max_revision(rv);
            match &latest {
                None => self
                    .cache
                    .evict_up_to(&cas.key, self.cluster.codec.to_commit(current)),
                Some(record) if record.is_tombstone() => {
                    self.cache.evict_up_to(&cas.key, record.mod_commit);
                }
                Some(_) => {}
            }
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
                revision: current,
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
                    let value = self
                        .resolve_live_value(tx, &cas.key, &visible, speculative)
                        .await?;
                    outcome.kv = Some(kv_from_meta(&cas.key, &visible, value));
                } else {
                    if let Some(spec) = speculative {
                        spec.discard("discard");
                    }
                    if let Some(record) = live {
                        self.cache.record_commit_hint(
                            &cas.key,
                            CommitHint {
                                commit: record.mod_commit,
                                chunks: record.header.chunks,
                            },
                        );
                    }
                }
                return Ok(WriteStep::Done(outcome));
            }

            let prev_kv = match &cas.then {
                Mutation::Delete => {
                    let Some(record) = live else {
                        if let Some(spec) = speculative {
                            spec.discard("discard");
                        }
                        return Ok(WriteStep::Done(outcome));
                    };
                    Some(
                        self.read_prev_kv_speculative(tx, &cas.key, record, speculative)
                            .await?,
                    )
                }
                Mutation::Put { lease, .. } => {
                    if *lease < 0 {
                        if let Some(spec) = speculative {
                            spec.discard("discard");
                        }
                        return Err(Error::LeaseNotFound);
                    }
                    if *lease > 0 {
                        let lease_key = lease_key.as_deref().expect("positive lease key packed");
                        let record = lease_raw
                            .as_deref()
                            .map(|raw| LeaseRecord::decode(raw, lease_key))
                            .transpose()?;
                        if !matches!(record, Some(record) if !record.revoking) {
                            if let Some(spec) = speculative {
                                spec.discard("discard");
                            }
                            return Err(Error::LeaseNotFound);
                        }
                    }
                    match live {
                        Some(record) => Some(
                            self.read_prev_kv_speculative(tx, &cas.key, record, speculative)
                                .await?,
                        ),
                        None => {
                            if let Some(spec) = speculative {
                                spec.discard("discard");
                            }
                            None
                        }
                    }
                }
            };
            (rv, latest, outcome, prev_kv)
        };

        txn.set_read_version(rv);
        match &cas.then {
            Mutation::Delete => {
                let record = latest
                    .as_ref()
                    .filter(|record| !record.is_tombstone())
                    .expect("delete live record checked");
                let prev_kv = prev_kv.expect("delete prev_kv loaded");
                txn.delete(&cas.key, record, prev_kv)?;
                outcome.deleted = 1;
            }
            Mutation::Put { value, lease } => {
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
        self.read_prev_kv_speculative::<std::future::Pending<Result<SpeculativeValue, Error>>>(
            tx, key, record, None,
        )
        .await
    }

    async fn read_prev_kv_speculative<F>(
        &self,
        tx: &Tx,
        key: &bytes::Bytes,
        record: &LatestRecord,
        speculative: Option<PendingSpeculative<'_, F>>,
    ) -> Result<KeyValue, Error>
    where
        F: Future<Output = Result<SpeculativeValue, Error>>,
    {
        let mod_rev = self.cluster.codec.to_revision(record.mod_commit);
        let visible = record
            .view(mod_rev)
            .ok_or_else(|| Error::data_loss("live record without view", key))?;
        let value = self
            .resolve_live_value(tx, key, &visible, speculative)
            .await?;
        Ok(kv_from_meta(key, &visible, value))
    }
}
