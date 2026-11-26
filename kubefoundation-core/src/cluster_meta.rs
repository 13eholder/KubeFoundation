use crate::Error;
use crate::fdb::{Fdb, StepOutcome, TxBudget, WritePolicy, WriteStep, not_committed_error, run_at};
use crate::layout::{Layout, Meta, SCHEMA_VERSION, decode_i64, decode_u64, encode_i64, encode_u64};
use crate::metrics::TxOp;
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

#[cfg(all(test, feature = "fdb-tests"))]
impl ClusterDb {
    pub(crate) fn new(db: Fdb, cluster_id: u64, base: i64) -> Self {
        Self {
            db,
            layout: Layout::new(cluster_id),
            codec: RevisionCodec::new(base),
        }
    }
}

pub(crate) async fn ensure_cluster_meta(db: &Fdb, layout: &Layout) -> Result<i64, Error> {
    let mut writer = db.write_tx(TxOp::ClusterMeta, TxBudget::SinglePoint)?;
    let existing = loop {
        let res = run_at(writer.deadline(), async {
            let tx = writer.tx();
            match tx.get(&layout.pack_meta_key(Meta::Base), false).await {
                Ok(None) => match tx.get_read_version().await {
                    Ok(base) => {
                        tx.set(&layout.pack_meta_key(Meta::Base), &encode_i64(base));
                        tx.set(
                            &layout.pack_meta_key(Meta::Schema),
                            &encode_u64(SCHEMA_VERSION),
                        );
                        tx.set(&layout.pack_meta_key(Meta::CompactRevision), &encode_i64(0));
                        Ok(WriteStep::Commit(None))
                    }
                    Err(err) => Err(Error::from(err)),
                },
                Ok(Some(base)) => match tx.get(&layout.pack_meta_key(Meta::Schema), false).await {
                    Ok(Some(schema_raw)) => match decode_u64(&schema_raw) {
                        Ok(schema) if schema == SCHEMA_VERSION => {
                            decode_i64(&base).map(|b| WriteStep::Done(Some(b)))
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
                    },
                    Ok(None) => Err(Error::data_loss("missing schema", b"")),
                    Err(err) => Err(Error::from(err)),
                },
                Err(err) => Err(Error::from(err)),
            }
        })
        .await;
        match writer
            .step(WritePolicy::Idempotent, false, res, |_| {})
            .await?
        {
            StepOutcome::Retry => {}
            StepOutcome::Committed { value: done, .. } => break done,
            StepOutcome::CommitUnknown => {
                writer.timeout();
                return Err(Error::Timeout);
            }
        }
    };
    match existing {
        Some(base) => Ok(base),
        None => {
            let base = db
                .read(TxOp::ClusterMeta, TxBudget::SinglePoint, |tx| async move {
                    let raw = tx
                        .get(&layout.pack_meta_key(Meta::Base), false)
                        .await?
                        .ok_or_else(not_committed_error)?;
                    Ok(raw)
                })
                .await?;
            decode_i64(&base)
        }
    }
}
