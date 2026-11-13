use crate::error::Error;
use crate::fdb::{MAX_ATTEMPTS, Read, TRANSACTION_TIMEOUT_CODE};
use crate::layout::{Meta, encode_i64};
use crate::store::{Store, read_meta};

impl Store {
    pub async fn compact(&self, revision: i64) -> Result<i64, Error> {
        if revision <= 0 {
            return Err(Error::Invalid("revision must be positive"));
        }
        let key = self.layout.pack_m_key(Meta::CompactRev);
        let value = encode_i64(revision);

        for _ in 0..MAX_ATTEMPTS {
            let tx = self.db.transaction()?;
            let rv = tx.read_version().await?;
            let current = self.codec.rv_upper(rv);
            let compact_cur = read_meta(&tx, &self.layout, Meta::CompactRev, Read::Tracked).await?;
            if revision > current {
                return Err(Error::FutureRevision);
            }
            if revision <= compact_cur {
                return Err(Error::Compacted);
            }
            tx.set(&key, &value);

            match tx.commit().await {
                Ok(_) => return Ok(current),
                Err(error)
                    if error.is_maybe_committed() || error.code() == TRANSACTION_TIMEOUT_CODE =>
                {
                    return Err(Error::CommitUnknown);
                }
                Err(error) if error.is_retryable() => continue,
                Err(error) => return Err(error.into()),
            }
        }

        Err(Error::Timeout)
    }
}
