// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use tokio::sync::watch;

use crate::Error;
use crate::fdb::Tx;
use crate::layout::{LEADER_STATE_ACTIVE, Layout, LeaderEpochRecord, Meta};
use crate::metrics::{LeaderTransition, record_leader_state, record_leader_transition};

pub(crate) struct LeaderFence {
    epoch: u64,
    owner: [u8; 16],
    lost: watch::Sender<bool>,
}

impl LeaderFence {
    pub(crate) fn new(epoch: u64, owner: [u8; 16]) -> Self {
        Self {
            epoch,
            owner,
            lost: watch::channel(false).0,
        }
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    pub(crate) fn matches(&self, record: &LeaderEpochRecord) -> bool {
        record.state == LEADER_STATE_ACTIVE
            && record.epoch == self.epoch
            && record.owner == self.owner
    }

    pub(crate) fn mark_lost(&self) {
        if !self.lost.send_replace(true) {
            record_leader_state(false, self.epoch);
            record_leader_transition(LeaderTransition::Lost);
        }
    }

    pub(crate) fn is_lost(&self) -> bool {
        *self.lost.borrow()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.lost.subscribe()
    }

    pub(crate) async fn check(&self, tx: &Tx, layout: &Layout) -> Result<(), Error> {
        self.check_inner(tx, layout, false).await
    }

    pub(crate) async fn check_read(&self, tx: &Tx, layout: &Layout) -> Result<(), Error> {
        self.check_inner(tx, layout, true).await
    }

    async fn check_inner(&self, tx: &Tx, layout: &Layout, snapshot: bool) -> Result<(), Error> {
        if self.is_lost() {
            return Err(Error::LeadershipLost);
        }
        let Some(raw) = tx
            .get(&layout.pack_meta_key(Meta::LeaderEpoch), snapshot)
            .await?
        else {
            self.mark_lost();
            return Err(Error::LeadershipLost);
        };
        let record = LeaderEpochRecord::decode(&raw, Meta::LeaderEpoch.name().as_bytes())?;
        if !self.matches(&record) {
            self.mark_lost();
            return Err(Error::LeadershipLost);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/election.rs"]
mod tests;
