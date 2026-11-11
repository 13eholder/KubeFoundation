use crate::error::Error;
use crate::fdb::{Attempt, Resolution};
use crate::layout::M_COMPACT_REV;
use crate::store::{Store, read_m, read_m_tracked};

impl Store {
    pub async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        self.runner
            .write(
                (self, revision, false),
                |tx, (store, revision, advanced)| {
                    let revision = *revision;
                    Box::pin(async move {
                        let layout = &store.layout;
                        let codec = store.codec;
                        let rv = tx.get_read_version().await.map_err(Error::from)?;
                        let current = codec.read_upper(rv)?;
                        let compact_cur = read_m_tracked(tx, layout, M_COMPACT_REV)
                            .await?
                            .ok_or_else(|| Error::data_loss("missing compact_rev", b""))?;
                        if revision > current {
                            return Err(Error::FutureRevision);
                        }
                        if revision <= compact_cur {
                            if *advanced {
                                return Ok(Attempt::ReadOnly(current));
                            }
                            return Err(Error::Compacted);
                        }
                        tx.set(&layout.m_key(M_COMPACT_REV), &revision.to_le_bytes());
                        *advanced = true;
                        Ok(Attempt::Commit {
                            attempt_read_version: rv,
                            finish: Box::new(move |_| Ok(current)),
                        })
                    })
                },
                |tx, _rv, (store, revision, _advanced)| {
                    Box::pin(async move {
                        let compact_now = read_m(tx, &store.layout, M_COMPACT_REV)
                            .await?
                            .ok_or_else(|| Error::data_loss("missing compact_rev", b""))?;
                        if compact_now >= *revision {
                            Ok(Resolution::Committed([0; 10]))
                        } else {
                            Ok(Resolution::NotCommitted)
                        }
                    })
                },
            )
            .await
    }
}
