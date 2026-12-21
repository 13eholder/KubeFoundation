// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Idempotent cluster metadata bootstrap (`Base`, `Schema`, `CompactRevision`) and shared handles.

use crate::Error;
use crate::fdb::{Fdb, TxBudget, TxOp, WritePolicy, WriteStep};
use crate::layout::{Layout, Meta, SCHEMA_VERSION, decode_i64, decode_u64, encode_i64, encode_u64};
use crate::rev::RevisionCodec;

/// Cluster-scoped bundle combining the FDB pool, key-space [`Layout`], and [`RevisionCodec`].
#[derive(Clone)]
pub(crate) struct ClusterDb {
    pub(crate) db: Fdb,
    pub(crate) layout: Layout,
    pub(crate) codec: RevisionCodec,
}

impl ClusterDb {
    /// Initializes cluster metadata on first boot or verifies [`SCHEMA_VERSION`] on existing clusters.
    ///
    /// # Errors
    /// Returns [`Error::Internal`] on schema mismatch and [`Error::DataLoss`] if `Meta::Base`
    /// exists without a valid `Meta::Schema`.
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

async fn ensure_cluster_meta(db: &Fdb, layout: &Layout) -> Result<i64, Error> {
    db.write(
        TxOp::ClusterMeta,
        WritePolicy::ReplaySafe,
        TxBudget::Op,
        layout,
        |tx, layout| {
            Box::pin(async move {
                let Some(base_raw) = tx.get(&layout.pack_meta_key(Meta::Base), false).await? else {
                    let base = tx.get_read_version().await?;
                    tx.set(&layout.pack_meta_key(Meta::Base), &encode_i64(base));
                    tx.set(
                        &layout.pack_meta_key(Meta::Schema),
                        &encode_u64(SCHEMA_VERSION),
                    );
                    tx.set(&layout.pack_meta_key(Meta::CompactRevision), &encode_i64(0));
                    return Ok(WriteStep::Commit(base));
                };
                let schema_raw = tx
                    .get(&layout.pack_meta_key(Meta::Schema), false)
                    .await?
                    .ok_or_else(|| {
                        Error::data_loss("missing schema", Meta::Schema.name().as_bytes())
                    })?;
                let schema = decode_u64(&schema_raw, Meta::Schema.name().as_bytes())?;
                if schema != SCHEMA_VERSION {
                    tracing::error!(
                        "schema mismatch, expect {}, actual {}",
                        SCHEMA_VERSION,
                        schema
                    );
                    return Err(Error::Internal("schema mismatch".into()));
                }
                decode_i64(&base_raw, Meta::Base.name().as_bytes()).map(WriteStep::Done)
            })
        },
    )
    .await
}
