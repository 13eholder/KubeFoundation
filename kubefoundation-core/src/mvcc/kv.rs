// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::Mvcc;
use super::cache::{CacheWritePolicy, CommitHint};
use super::value::race_prefetch;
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
                &mut prefetch,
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
                Compare::Always => true,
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
                match live {
                    Some(record) if cas.get_on_failure => {
                        outcome.kv = Some(
                            self.live_kv(
                                tx,
                                &cas.key,
                                record,
                                prefetch,
                                CacheWritePolicy::FillValue,
                            )
                            .await?,
                        );
                    }
                    Some(record) => self.cache.record_commit_hint(
                        &cas.key,
                        CommitHint {
                            commit: record.mod_commit,
                            raw_len: record.header.raw_len,
                            chunks: record.header.chunks,
                        },
                    ),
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
            let prev_kv = match live {
                Some(record) => Some(
                    self.live_kv(tx, &cas.key, record, prefetch, CacheWritePolicy::EvictOnly)
                        .await?,
                ),
                None if matches!(cas.then, Mutation::Delete) => {
                    return Ok(WriteStep::Done(outcome));
                }
                None => None,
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
}
