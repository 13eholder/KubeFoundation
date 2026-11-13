mod compact;
mod counter;
mod range;
mod txn;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

use bytes::Buf;
pub use counter::fast_path_resource;

use crate::config::Config;
use crate::error::Error;
use crate::fdb::{self, Attempt, Commit, FDB, MAX_ATTEMPTS, Read, Tx};
use crate::layout::{Layout, Meta, SCHEMA_VERSION};
use crate::rev::{CommitVersion, RevisionCodec};

pub const SCAN_BATCH: usize = 256;
pub const SCAN_CONCURRENCY: usize = 8;

fn transaction(db: &FDB, attempt: &mut Attempt) -> Result<Tx, Error> {
    match attempt.transaction(db) {
        Ok(Some(tx)) => Ok(tx),
        Ok(None) => Err(Error::CommitUnknown),
        Err(_) if attempt.uncertain().is_some() => Err(Error::CommitUnknown),
        Err(e) => Err(e.into()),
    }
}

fn retry(attempt: &Attempt, error: Error) -> Result<(), Error> {
    match error {
        Error::Fdb(e) if attempt.retry(e) => Ok(()),
        _ if attempt.uncertain().is_some() => Err(Error::CommitUnknown),
        e => Err(e),
    }
}

async fn commit(
    attempt: &mut Attempt,
    tx: Tx,
    read_version: i64,
) -> Result<Option<CommitVersion>, Error> {
    match attempt.commit(tx, read_version).await? {
        Commit::Committed(stamp) => {
            let vs10: [u8; 10] = stamp
                .as_ref()
                .try_into()
                .map_err(|_| Error::CommitUnknown)?;
            Ok(Some(CommitVersion::from_vs10(&vs10)))
        }
        Commit::Retry => Ok(None),
        Commit::Unknown => Err(Error::CommitUnknown),
    }
}

pub struct Store {
    cluster_id: u64,
    member_id: u64,
    db: FDB,
    layout: Layout,
    codec: RevisionCodec,
}

pub fn new_req_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).expect("getrandom cannot fail in practice");
    id
}

fn request_marker(req_id: &[u8; 16], result: i64) -> [u8; 24] {
    let mut marker = [0u8; 24];
    marker[..16].copy_from_slice(req_id);
    marker[16..].copy_from_slice(&result.to_le_bytes());
    marker
}

fn request_result(marker: &[u8], req_id: &[u8; 16]) -> Result<Option<i64>, Error> {
    if marker.len() != 24 {
        return Err(Error::data_loss("bad request marker", b""));
    }
    if marker[..16] != *req_id {
        return Ok(None);
    }
    Ok(Some(Layout::decode_meta(&marker[16..])?))
}

pub(crate) async fn read_meta_required(
    tx: &Tx,
    layout: &Layout,
    name: Meta,
    read: Read,
) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.m_key(name), read)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))?;
    Layout::decode_meta(&raw)
}

impl Store {
    pub async fn open(config: Config) -> Result<Self, Error> {
        let (net, db) = fdb::start(&config.cluster_file)?;
        let fdb = FDB::new(db, net.into());

        Self::bootstrap(fdb, config.cluster_id).await
    }

    async fn bootstrap(db: FDB, cluster_id: u64) -> Result<Self, Error> {
        let (base, member_id) = db
            .write(|db, mut attempt| async move {
                let layout = Layout::new(cluster_id);

                loop {
                    attempt.attempts += 1;
                    if attempt.attempts >= MAX_ATTEMPTS {
                        return Err(Error::Timeout);
                    }

                    let tx = db.transaction()?;
                    let base = tx.get(&layout.m_key(Meta::Base), Read::Tracked).await?;
                    match base {
                        None => {
                            // bootstrap
                            let base = tx.read_version().await?;
                            tx.set(&layout.m_key(Meta::Base), &base.to_le_bytes());
                            tx.set(&layout.m_key(Meta::Schema), &SCHEMA_VERSION.to_le_bytes());
                            tx.set(&layout.m_key(Meta::MemberSeq), &1i64.to_le_bytes());
                            tx.set(&layout.m_key(Meta::CompactRev), &0i64.to_le_bytes());

                            match tx.commit().await {
                                Ok(_) => return Ok((base, 1u64)),
                                Err(e) if e.is_retryable() || e.is_maybe_committed() => continue,
                                Err(e) => return Err(Error::from(e)),
                            }
                        }
                        Some(mut base) => {
                            // recover
                            let schema =
                                read_meta_required(&tx, &layout, Meta::Schema, Read::Tracked)
                                    .await?;

                            if schema != SCHEMA_VERSION as i64 {
                                tracing::error!(
                                    "schema mismatch, expect {}, actual {}",
                                    SCHEMA_VERSION,
                                    schema
                                );
                                return Err(Error::Internal("schema mismatch".into()));
                            }

                            let member_id =
                                read_meta_required(&tx, &layout, Meta::MemberSeq, Read::Tracked)
                                    .await?;

                            tx.set(
                                &layout.m_key(Meta::MemberSeq),
                                &(member_id + 1).to_le_bytes(),
                            );

                            match tx.commit().await {
                                Ok(_) => return Ok((base.get_i64_le(), (member_id + 1) as u64)),
                                Err(e) if e.is_retryable() || e.is_maybe_committed() => continue,
                                Err(e) => return Err(Error::from(e)),
                            }
                        }
                    }
                }
            })
            .await?;

        Ok(Store {
            cluster_id,
            member_id,
            db,
            layout: Layout::new(cluster_id),
            codec: RevisionCodec::new(base),
        })
    }

    pub fn member_id(&self) -> u64 {
        self.member_id
    }

    pub fn cluster_id(&self) -> u64 {
        self.cluster_id
    }
}
