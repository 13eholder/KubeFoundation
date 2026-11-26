use crate::Error;
use crate::cluster_meta::ClusterDb;
use crate::fdb::{ReadOutcome, TxBudget, run_at};
use crate::metrics::{TxOp, record_storage_status};

#[derive(Clone)]
pub(crate) struct StorageStatus(ClusterDb);

impl StorageStatus {
    pub(crate) fn new(cluster: ClusterDb) -> Self {
        Self(cluster)
    }

    pub(crate) async fn health_check(&self) -> Result<(), Error> {
        self.0.db.health_check().await.map_err(Error::from)
    }

    pub(crate) async fn main_thread_busyness(&self) -> Result<f64, Error> {
        self.0.db.main_thread_busyness().await.map_err(Error::from)
    }

    pub(crate) async fn status(&self) -> Result<(i64, i64), Error> {
        let (begin, end) = self.0.layout.cluster_range();
        let codec = self.0.codec;
        let mut reader = self
            .0
            .db
            .read_tx(TxOp::StorageStatus, TxBudget::SinglePoint)?;
        let (revision, size) = loop {
            let res = run_at(reader.deadline(), async {
                let tx = reader.tx();
                let (rv, size) = futures::try_join!(
                    tx.get_read_version(),
                    tx.get_estimated_range_size_bytes(&begin, &end),
                )?;
                Ok((codec.max_revision(rv), size))
            })
            .await;
            if let ReadOutcome::Done(result) = reader.step(res).await? {
                break result;
            }
        };
        record_storage_status(revision, size);
        Ok((revision, size))
    }
}
