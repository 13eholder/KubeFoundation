use super::Store;
use crate::Error;
use crate::fdb::{CommitWitness, MutationType, RecoveryPoll, Tx, WriteStep};
use crate::layout::REQUEST_RECEIPT_LEN;
use crate::metrics::{RecoveryKind, TxOp};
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
            key: store.layout.pack_req_key(store.fence.epoch(), seq),
            recovery_kind,
        }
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
    pub(crate) async fn clear_req_receipts(&self, safe_seq: u64) -> Result<(), Error> {
        let (begin, end) = self.layout.req_clear_range(self.fence.epoch(), safe_seq);
        let mut w = self.db.write_tx(TxOp::ReceiptGc)?;
        loop {
            let res = {
                let tx = w.tx();
                async {
                    self.fence_leader(tx).await?;
                    tx.clear_range(&begin, &end);
                    Ok(WriteStep::Commit(()))
                }
                .await
            };
            if let Some(()) = w.step(res).await? {
                return Ok(());
            }
        }
    }

    pub(super) fn prepare_receipt(&self, tx: &Tx, seq: u64) -> Result<(), Error> {
        let key = self.layout.pack_req_key(self.fence.epoch(), seq);
        tx.add_read_conflict(&key)?;
        let mut param = [0xFFu8; REQUEST_RECEIPT_LEN + 4];
        param[REQUEST_RECEIPT_LEN..].copy_from_slice(&0u32.to_le_bytes());
        tx.atomic_op(&key, &param, MutationType::SetVersionstampedValue);
        Ok(())
    }
}
