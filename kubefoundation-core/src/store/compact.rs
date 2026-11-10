use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::Error;
use crate::fdb::{Attempt, Resolution};
use crate::layout::M_COMPACT_REV;
use crate::store::{Store, read_m, read_m_tracked};

impl Store {
    pub async fn compact(&self, revision: i64) -> Result<i64, Error> {
        let layout = self.layout.clone();
        let codec = self.codec;
        let advanced = Arc::new(AtomicBool::new(false));
        let outcome: Result<i64, Error> = self
            .runner
            .write(
                |tx| {
                    let layout = layout.clone();
                    let advanced = advanced.clone();
                    Box::pin(async move {
                        if revision <= 0 {
                            return Err(Error::Invalid("revision must be positive"));
                        }
                        let rv = tx.get_read_version().await.map_err(Error::from)?;
                        let current = codec.read_upper(rv)?;
                        let compact_cur = read_m_tracked(tx, &layout, M_COMPACT_REV)
                            .await?
                            .ok_or_else(|| Error::data_loss("missing compact_rev", b""))?;
                        if revision > current {
                            return Err(Error::FutureRevision);
                        }
                        if revision <= compact_cur {
                            if advanced.load(Ordering::Relaxed) {
                                return Ok(Attempt::ReadOnly(Ok(current)));
                            }
                            return Ok(Attempt::ReadOnly(Err(Error::Compacted)));
                        }
                        tx.set(&layout.m_key(M_COMPACT_REV), &revision.to_le_bytes());
                        advanced.store(true, Ordering::Relaxed);
                        Ok(Attempt::Commit {
                            attempt_read_version: rv,
                            finish: Box::new(move |_| Ok(Ok(current))),
                        })
                    })
                },
                |tx, _rv| {
                    let layout = layout.clone();
                    Box::pin(async move {
                        let compact_now = read_m(tx, &layout, M_COMPACT_REV)
                            .await?
                            .ok_or_else(|| Error::data_loss("missing compact_rev", b""))?;
                        if compact_now >= revision {
                            Ok(Resolution::Committed([0; 10]))
                        } else {
                            Ok(Resolution::NotCommitted)
                        }
                    })
                },
            )
            .await?;
        outcome
    }
}
