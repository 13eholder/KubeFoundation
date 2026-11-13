mod compact;
mod range;
mod txn;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

pub use range::fast_path_resource;

use crate::config::Config;
use crate::error::Error;
use crate::fdb::{self, FDB, MAX_ATTEMPTS, Read, Tx};
use crate::layout::{Layout, Meta, SCHEMA_VERSION, decode_i64, encode_i64, encode_u64};
use crate::rev::RevisionCodec;

pub const SCAN_BATCH: usize = 256;
pub const SCAN_CONCURRENCY: usize = 8;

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

impl Store {
    pub async fn open(config: Config) -> Result<Self, Error> {
        let (net, db) = fdb::start(&config.cluster_file)?;
        let fdb = FDB::new(db, net.into());

        Self::bootstrap(fdb, config.cluster_id).await
    }

    async fn bootstrap(db: FDB, cluster_id: u64) -> Result<Self, Error> {
        let layout = Layout::new(cluster_id);
        let mut result = None;

        for _ in 0..MAX_ATTEMPTS {
            let tx = db.transaction()?;
            let base = tx
                .get(&layout.pack_m_key(Meta::Base), Read::Tracked)
                .await?;
            match base {
                None => {
                    let base = tx.read_version().await?;
                    tx.set(&layout.pack_m_key(Meta::Base), &encode_i64(base));
                    tx.set(
                        &layout.pack_m_key(Meta::Schema),
                        &encode_u64(SCHEMA_VERSION),
                    );
                    tx.set(&layout.pack_m_key(Meta::MemberId), &encode_i64(1));
                    tx.set(&layout.pack_m_key(Meta::CompactRev), &encode_i64(0));

                    match tx.commit().await {
                        Ok(_) => {
                            result = Some((base, 1u64));
                            break;
                        }
                        Err(e) if e.is_retryable() || e.is_maybe_committed() => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
                Some(base) => {
                    let schema = read_meta(&tx, &layout, Meta::Schema, Read::Tracked).await?;
                    if schema != SCHEMA_VERSION as i64 {
                        tracing::error!(
                            "schema mismatch, expect {}, actual {}",
                            SCHEMA_VERSION,
                            schema
                        );
                        return Err(Error::Internal("schema mismatch".into()));
                    }

                    let member_id = read_meta(&tx, &layout, Meta::MemberId, Read::Tracked).await?;
                    tx.set(
                        &layout.pack_m_key(Meta::MemberId),
                        &encode_i64(member_id + 1),
                    );

                    match tx.commit().await {
                        Ok(_) => {
                            result = Some((decode_i64(&base)?, (member_id + 1) as u64));
                            break;
                        }
                        Err(e) if e.is_retryable() || e.is_maybe_committed() => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }

        let (base, member_id) = result.ok_or(Error::Timeout)?;
        Ok(Store {
            cluster_id,
            member_id,
            db,
            layout,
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

pub(crate) async fn read_meta(
    tx: &Tx,
    layout: &Layout,
    name: Meta,
    read: Read,
) -> Result<i64, Error> {
    let raw = tx
        .get(&layout.pack_m_key(name), read)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))?;
    decode_i64(&raw)
}
