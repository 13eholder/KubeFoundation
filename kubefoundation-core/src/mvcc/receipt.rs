use std::collections::BTreeSet;
use std::sync::Mutex;

use super::Mvcc;
use super::write::{Plan, Protocol};
use crate::Error;
use crate::fdb::{CommitWitness, MutationType, RecoveryPoll, Tx};
use crate::layout::REQUEST_RECEIPT_LEN;
use crate::metrics::{RecoveryKind, TxOp, record_req_receipt_inflight};
use crate::rev::CommitVersion;

struct SeqState {
    next_seq: u64,
    inflight: BTreeSet<u64>,
    last_cleared: Option<u64>,
}

pub(super) struct SeqTracker {
    state: Mutex<SeqState>,
}

impl SeqTracker {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(SeqState {
                next_seq: 0,
                inflight: BTreeSet::new(),
                last_cleared: None,
            }),
        }
    }

    pub(crate) fn acquire(&self) -> SeqGuard<'_> {
        let mut state = self.state.lock().expect("seq tracker mutex poisoned");
        let seq = state.next_seq;
        state.next_seq += 1;
        state.inflight.insert(seq);
        SeqGuard { tracker: self, seq }
    }

    #[cfg(all(test, feature = "fdb-tests"))]
    pub(crate) fn safe_seq(&self) -> u64 {
        let state = self.state.lock().expect("seq tracker mutex poisoned");
        state.inflight.first().copied().unwrap_or(state.next_seq)
    }

    fn snapshot(&self) -> (usize, u64, Option<u64>) {
        let state = self.state.lock().expect("seq tracker mutex poisoned");
        let safe = state.inflight.first().copied().unwrap_or(state.next_seq);
        (state.inflight.len(), safe, state.last_cleared)
    }

    fn mark_cleared(&self, safe_seq: u64) {
        let mut state = self.state.lock().expect("seq tracker mutex poisoned");
        state.last_cleared = Some(safe_seq);
    }

    fn release(&self, seq: u64) {
        let mut state = self.state.lock().expect("seq tracker mutex poisoned");
        state.inflight.remove(&seq);
    }
}

pub(crate) struct SeqGuard<'a> {
    tracker: &'a SeqTracker,
    seq: u64,
}

impl SeqGuard<'_> {
    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }
}

impl Drop for SeqGuard<'_> {
    fn drop(&mut self) {
        self.tracker.release(self.seq);
    }
}

pub(super) struct ReceiptWitness<'a> {
    mvcc: &'a Mvcc,
    key: Vec<u8>,
    recovery_kind: RecoveryKind,
}

impl<'a> ReceiptWitness<'a> {
    pub(super) fn new(mvcc: &'a Mvcc, recovery_kind: RecoveryKind, seq: u64) -> Self {
        Self {
            mvcc,
            key: mvcc
                .cluster
                .layout
                .pack_receipt_key(mvcc.fence.epoch(), seq),
            recovery_kind,
        }
    }

    pub(super) fn prepare(&self, tx: &Tx) -> Result<(), Error> {
        tx.add_read_conflict(&self.key)?;
        let mut param = [0xFFu8; REQUEST_RECEIPT_LEN + 4];
        param[REQUEST_RECEIPT_LEN..].copy_from_slice(&0u32.to_le_bytes());
        tx.atomic_op(&self.key, &param, MutationType::SetVersionstampedValue);
        Ok(())
    }
}

impl CommitWitness for ReceiptWitness<'_> {
    type Committed = CommitVersion;

    const NEEDS_VERSIONSTAMP: bool = true;

    fn kind(&self) -> RecoveryKind {
        self.recovery_kind
    }

    fn barrier_key(&self) -> &[u8] {
        &self.key
    }

    fn from_versionstamp(cv: Option<CommitVersion>) -> Self::Committed {
        cv.expect("receipt witness requires versionstamp")
    }

    async fn probe(&self, tx: &Tx) -> Result<RecoveryPoll<Self::Committed>, Error> {
        match find_receipt_by_key(tx, &self.key).await? {
            Some(commit) => Ok(RecoveryPoll::Committed(commit)),
            None => Ok(RecoveryPoll::Pending),
        }
    }

    async fn fence(&self, tx: &Tx) -> Result<(), Error> {
        self.mvcc.fence_leader(tx).await
    }
}

pub(super) async fn find_receipt_by_key(
    tx: &Tx,
    key: &[u8],
) -> Result<Option<CommitVersion>, Error> {
    let Some(raw) = tx.get(key, false).await? else {
        return Ok(None);
    };
    let vs10: [u8; REQUEST_RECEIPT_LEN] = raw
        .as_ref()
        .try_into()
        .map_err(|_| Error::data_loss("bad req receipt length", key))?;
    Ok(Some(CommitVersion::from_vs10(&vs10)))
}

impl Mvcc {
    pub(crate) async fn clear_receipts(&self) -> Result<(), Error> {
        let (inflight, safe_seq, last_cleared) = self.receipt_seq.snapshot();
        record_req_receipt_inflight(inflight);
        if last_cleared == Some(safe_seq) {
            return Ok(());
        }
        let (begin, end) = self
            .cluster
            .layout
            .receipt_clear_range(self.fence.epoch(), safe_seq);
        self.write(
            TxOp::ReceiptGc,
            Protocol::Idempotent {
                notify_committed: false,
            },
            &(begin, end),
            |mvcc, (begin, end), txn| {
                Box::pin(async move {
                    mvcc.fence_leader(txn.tx()).await?;
                    txn.tx().clear_range(begin, end);
                    Ok(Plan::Commit(()))
                })
            },
        )
        .await?;
        self.receipt_seq.mark_cleared(safe_seq);
        Ok(())
    }
}
