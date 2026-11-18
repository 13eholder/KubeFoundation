use super::Store;
use crate::Error;
use crate::fdb::{CommitWitness, MutationType, RecoveryPoll, Tx, WriteStep};
use crate::layout::REQUEST_RECEIPT_LEN;
use crate::metrics::{RecoveryKind, TxOp, record_req_receipt_inflight};
use crate::rev::CommitVersion;

pub(super) struct ReceiptWitness<'a> {
    store: &'a Store,
    key: Vec<u8>,
    recovery_kind: RecoveryKind,
}

impl<'a> ReceiptWitness<'a> {
    pub(super) fn new(store: &'a Store, recovery_kind: RecoveryKind, seq: u64) -> Self {
        Self {
            store,
            key: store
                .cluster
                .layout
                .pack_receipt_key(store.fence.epoch(), seq),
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
        self.store.fence_leader(tx).await
    }
}

pub(super) struct ReceiptGc {
    last_cleared: Option<u64>,
}

impl ReceiptGc {
    pub(super) fn new() -> Self {
        Self { last_cleared: None }
    }

    pub(super) async fn step(&mut self, store: &Store) -> Result<(), Error> {
        record_req_receipt_inflight(store.receipt_inflight());
        let safe = store.receipt_safe_seq();
        if self.last_cleared != Some(safe) {
            store.clear_receipts(safe).await?;
            self.last_cleared = Some(safe);
        }
        Ok(())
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

impl Store {
    pub(crate) async fn clear_receipts(&self, safe_seq: u64) -> Result<(), Error> {
        let (begin, end) = self
            .cluster
            .layout
            .receipt_clear_range(self.fence.epoch(), safe_seq);
        let mut writer = self.cluster.db.write_tx(TxOp::ReceiptGc)?;
        loop {
            let res = {
                let tx = writer.tx();
                async {
                    self.fence_leader(tx).await?;
                    tx.clear_range(&begin, &end);
                    Ok(WriteStep::Commit(()))
                }
                .await
            };
            if let Some(()) = writer.step(res).await? {
                return Ok(());
            }
        }
    }
}
