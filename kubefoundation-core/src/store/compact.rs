use crate::error::Error;
use crate::fdb::{Attempt, Read, Resolution};
use crate::layout::Meta;
use crate::rev::CommitVersion;
use crate::store::{Store, read_meta_required};

impl Store {
    pub async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let mut writes = Vec::new();
        self.layout
            .set_meta(&mut writes, Meta::CompactRev, revision);
        let (current, _) = self
            .runner
            .write(
                (self, revision, false, writes),
                |tx, (store, revision, advanced, writes)| {
                    let revision = *revision;
                    Box::pin(async move {
                        let layout = &store.layout;
                        let codec = store.codec;
                        let rv = tx.read_version().await?;
                        let current = codec.read_upper(rv);
                        let compact_cur =
                            read_meta_required(tx, layout, Meta::CompactRev, Read::Tracked).await?;
                        if revision > current {
                            return Err(Error::FutureRevision);
                        }
                        if revision <= compact_cur {
                            if *advanced {
                                return Ok(Attempt::ReadOnly(current));
                            }
                            return Err(Error::Compacted);
                        }
                        tx.stage(writes);
                        *advanced = true;
                        Ok(Attempt::Commit {
                            attempt_read_version: rv,
                            result: current,
                        })
                    })
                },
                |tx, _rv, (store, revision, _advanced, _writes)| {
                    Box::pin(async move {
                        let compact_now =
                            read_meta_required(tx, &store.layout, Meta::CompactRev, Read::Snapshot)
                                .await?;
                        if compact_now >= *revision {
                            Ok(Resolution::Committed(CommitVersion::ZERO))
                        } else {
                            Ok(Resolution::NotCommitted)
                        }
                    })
                },
            )
            .await?;
        Ok(current)
    }
}
