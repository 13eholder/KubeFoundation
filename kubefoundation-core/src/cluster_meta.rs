use crate::Error;
use crate::fdb::{Fdb, WriteStep, not_committed_error};
use crate::layout::{Layout, Meta, SCHEMA_VERSION, decode_i64, encode_i64, encode_u64};
use crate::metrics::TxOp;

pub(crate) async fn ensure_cluster_meta(db: &Fdb, layout: &Layout) -> Result<i64, Error> {
    let mut w = db.write_tx(TxOp::ElectionMeta)?;
    let existing = loop {
        let tx = w.tx();
        let res = match tx.get(&layout.pack_meta_key(Meta::Base), false).await {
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
                Ok(Some(schema_raw)) => match decode_i64(&schema_raw) {
                    Ok(schema) if schema == SCHEMA_VERSION as i64 => {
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
        };
        if let Some(done) = w.step(res).await? {
            break done;
        }
    };
    match existing {
        Some(base) => Ok(base),
        None => {
            let base = db
                .read(TxOp::ElectionMeta, |tx| async move {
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
