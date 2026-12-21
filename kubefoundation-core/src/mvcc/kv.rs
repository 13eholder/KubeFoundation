// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::Mvcc;
use super::cache::{CacheWritePolicy, CommitHint};
use super::value::{kv_from_meta, race_prefetch};
use super::write::{MvccTxn, validate_cas};
use crate::Error;
use crate::command::{CasTxn, Compare, Mutation, TxnOutcome};
use crate::fdb::{TxBudget, TxOp, WriteStep};
use crate::layout::{LatestRecord, LeaseRecord};

impl Mvcc {
    pub(crate) async fn cas_txn(&self, cas: CasTxn) -> Result<TxnOutcome, Error> {
        validate_cas(&cas)?;
        if self.fence.is_lost() {
            return Err(Error::LeadershipLost);
        }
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

    /// Prepares a single-key CAS transaction inside one FDB read-write attempt.
    ///
    /// Reads `read_version`, non-snapshot `LeaderFence`, `SUB_LATEST`, and (for positive-lease
    /// puts) `SUB_LEASE` concurrently so lease revocation conflicts via FDB OCC. Skips commit on
    /// failed compare or missing delete.
    pub(super) async fn prepare_cas(
        &self,
        txn: &mut MvccTxn<'_>,
        cas: &CasTxn,
    ) -> Result<WriteStep<TxnOutcome>, Error> {
        let latest_key = self.cluster.layout.pack_latest_key(&cas.key);
        let (mut outcome, previous) = {
            let tx = txn.tx();
            let lease_key = match &cas.then {
                Mutation::Put { lease, .. } if *lease > 0 => Some(
                    self.cluster
                        .layout
                        .pack_lease_record_key(self.cluster.codec.to_commit(*lease)),
                ),
                _ => None,
            };
            let mut prefetch = if matches!(cas.compare, Compare::Mod(0) | Compare::Version(0)) {
                None
            } else {
                self.prefetch_live(tx, &cas.key)
            };
            let (rv, (), latest_raw, lease_raw) = race_prefetch(
                async {
                    futures::try_join!(
                        async { tx.get_read_version().await.map_err(Error::from) },
                        self.fence_leader(tx),
                        async { tx.get(&latest_key, false).await.map_err(Error::from) },
                        async {
                            match lease_key.as_deref() {
                                Some(key) => tx.get(key, false).await.map_err(Error::from),
                                None => Ok(None),
                            }
                        },
                    )
                },
                &mut prefetch,
            )
            .await?;

            let latest = latest_raw
                .as_deref()
                .map(|raw| LatestRecord::decode(raw, &cas.key))
                .transpose()?;
            let current = self.cluster.codec.max_revision(rv);
            let live = match latest {
                Some(record) => {
                    let meta = record.view(self.cluster.codec.to_revision(record.mod_commit));
                    if meta.is_none() {
                        self.cache.evict_up_to(&cas.key, record.mod_commit);
                    }
                    meta
                }
                None => {
                    self.cache
                        .evict_up_to(&cas.key, self.cluster.codec.to_commit(current));
                    None
                }
            };
            let matched = match cas.compare {
                Compare::Always => true,
                Compare::Mod(expected) => live.map_or(0, |meta| meta.mod_rev) == expected,
                Compare::Version(expected) => live.map_or(0, |meta| meta.version) == expected,
            };
            let mut outcome = TxnOutcome {
                succeeded: matched,
                revision: current,
                deleted: 0,
                kv: None,
            };

            if !matched {
                match live {
                    Some(meta) if cas.get_on_failure => {
                        let value = self
                            .live_value(tx, &cas.key, &meta, prefetch, CacheWritePolicy::FillValue)
                            .await?;
                        outcome.kv = Some(kv_from_meta(&cas.key, &meta, value));
                    }
                    Some(meta) => self
                        .cache
                        .record_commit_hint(&cas.key, CommitHint::from_meta(&meta)),
                    None => {}
                }
                return Ok(WriteStep::Done(outcome));
            }

            if let Mutation::Put { lease, .. } = &cas.then {
                if *lease < 0 {
                    return Err(Error::LeaseNotFound);
                }
                if *lease > 0 {
                    let lease_key = lease_key.as_deref().expect("positive lease key packed");
                    let record = lease_raw
                        .as_deref()
                        .map(|raw| LeaseRecord::decode(raw, lease_key))
                        .transpose()?;
                    if !matches!(record, Some(record) if !record.revoking) {
                        return Err(Error::LeaseNotFound);
                    }
                }
            }
            let previous = match live {
                Some(meta) => Some(self.previous_value(tx, &cas.key, &meta, prefetch).await?),
                None => None,
            };
            (outcome, previous)
        };

        txn.set_read_revision(outcome.revision);
        match &cas.then {
            Mutation::Delete => {
                let Some(previous) = previous else {
                    return Ok(WriteStep::Done(outcome));
                };
                if previous.kv.lease != 0 {
                    txn.detach(previous.kv.lease, &cas.key);
                }
                txn.delete(&latest_key, previous)?;
                outcome.deleted = 1;
            }
            Mutation::Put { value, lease } => {
                txn.put(&cas.key, &latest_key, value, *lease, previous)?;
            }
        }
        Ok(WriteStep::Commit(outcome))
    }
}
