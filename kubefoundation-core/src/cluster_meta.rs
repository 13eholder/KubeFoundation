use crate::Error;
use crate::fdb::{Fdb, TxBudget, WritePolicy, WriteStep};
use crate::layout::{Layout, Meta, SCHEMA_VERSION, decode_i64, decode_u64, encode_i64, encode_u64};
use crate::metrics::{TxOp, record_storage_status};
use crate::rev::RevisionCodec;

#[derive(Clone)]
pub(crate) struct ClusterDb {
    pub(crate) db: Fdb,
    pub(crate) layout: Layout,
    pub(crate) codec: RevisionCodec,
}

impl ClusterDb {
    pub(crate) async fn open(db: Fdb, cluster_id: u64) -> Result<Self, Error> {
        let layout = Layout::new(cluster_id);
        let base = ensure_cluster_meta(&db, &layout).await?;
        Ok(Self {
            db,
            layout,
            codec: RevisionCodec::new(base),
        })
    }
}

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
        let (revision, size) = self
            .0
            .db
            .read(
                TxOp::StorageStatus,
                TxBudget::Op,
                &(begin.as_slice(), end.as_slice(), codec),
                |tx, &(begin, end, codec)| {
                    Box::pin(async move {
                        let (rv, size) = futures::try_join!(
                            tx.get_read_version(),
                            tx.get_estimated_range_size_bytes(begin, end),
                        )?;
                        Ok((codec.max_revision(rv), size))
                    })
                },
            )
            .await?;
        record_storage_status(revision, size);
        Ok((revision, size))
    }
}

pub(crate) async fn ensure_cluster_meta(db: &Fdb, layout: &Layout) -> Result<i64, Error> {
    db.write(
        TxOp::ClusterMeta,
        WritePolicy::ReplaySafe,
        TxBudget::Op,
        layout,
        |tx, layout| {
            Box::pin(async move {
                match tx.get(&layout.pack_meta_key(Meta::Base), false).await {
                    Ok(None) => match tx.get_read_version().await {
                        Ok(base) => {
                            tx.set(&layout.pack_meta_key(Meta::Base), &encode_i64(base));
                            tx.set(
                                &layout.pack_meta_key(Meta::Schema),
                                &encode_u64(SCHEMA_VERSION),
                            );
                            tx.set(&layout.pack_meta_key(Meta::CompactRevision), &encode_i64(0));
                            Ok(WriteStep::Commit(base))
                        }
                        Err(err) => Err(Error::from(err)),
                    },
                    Ok(Some(base)) => {
                        match tx.get(&layout.pack_meta_key(Meta::Schema), false).await {
                            Ok(Some(schema_raw)) => {
                                match decode_u64(&schema_raw, Meta::Schema.name().as_bytes()) {
                                    Ok(schema) if schema == SCHEMA_VERSION => {
                                        decode_i64(&base, Meta::Base.name().as_bytes())
                                            .map(WriteStep::Done)
                                    }
                                    Ok(schema) => {
                                        tracing::error!(
                                            "schema mismatch, expect {}, actual {}",
                                            SCHEMA_VERSION,
                                            schema
                                        );
                                        Err(Error::Internal("schema mismatch".into()))
                                    }
                                    Err(err) => Err(err),
                                }
                            }
                            Ok(None) => Err(Error::data_loss(
                                "missing schema",
                                Meta::Schema.name().as_bytes(),
                            )),
                            Err(err) => Err(Error::from(err)),
                        }
                    }
                    Err(err) => Err(Error::from(err)),
                }
            })
        },
    )
    .await
}
