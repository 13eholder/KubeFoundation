use crate::error::Error;
use crate::fdb::{Read, Tx};
use crate::layout::{Layout, Meta};
use crate::store::{Store, new_req_id, read_meta_required, request_marker, request_result, write};

pub(super) async fn resolve_compact(
    tx: &Tx<'_>,
    store: &Store,
    revision: i64,
    req_id: &[u8; 16],
    marker_key: &[u8],
) -> Result<Option<i64>, Error> {
    let marker = tx.get(marker_key, Read::Tracked).await?;
    if let Some(current) = marker
        .as_deref()
        .map(|bytes| request_result(bytes, req_id))
        .transpose()?
        .flatten()
    {
        return Ok(Some(current));
    }
    let compact_now =
        read_meta_required(tx, &store.layout, Meta::CompactRev, Read::Tracked).await?;
    if compact_now >= revision {
        return Err(Error::CommitUnknown);
    }
    Ok(None)
}

impl Store {
    pub async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let key = self.layout.m_key(Meta::CompactRev);
        let value = Layout::encode_meta(revision);
        let marker_key = self.layout.m_key(Meta::CompactRequest);
        let req_id = new_req_id();
        write(&self.runner, |mut write| async move {
            loop {
                let tx = write.transaction()?;
                let wrapped = Tx::new(&tx);
                if write.uncertain().is_some() {
                    match resolve_compact(&wrapped, self, revision, &req_id, &marker_key).await {
                        Ok(Some(current)) => return Ok(current),
                        Ok(None) => write.not_found(),
                        Err(e @ Error::DataLoss(_)) => return Err(e),
                        Err(e) => {
                            write.retry(e)?;
                            continue;
                        }
                    }
                }
                let result = async {
                    let rv = wrapped.read_version().await?;
                    let current = self.codec.read_upper(rv);
                    let compact_cur =
                        read_meta_required(&wrapped, &self.layout, Meta::CompactRev, Read::Tracked)
                            .await?;
                    if revision > current {
                        return Err(Error::FutureRevision);
                    }
                    if revision <= compact_cur {
                        return Err(Error::Compacted);
                    }
                    tx.set(&key, &value);
                    tx.set(&marker_key, &request_marker(&req_id, current));
                    Ok::<_, Error>((rv, current))
                }
                .await;
                let (rv, current) = match result {
                    Ok(result) => result,
                    Err(e) => {
                        write.retry(e)?;
                        continue;
                    }
                };
                if write.commit(tx, rv).await?.is_some() {
                    return Ok(current);
                }
            }
        })
        .await
    }
}
