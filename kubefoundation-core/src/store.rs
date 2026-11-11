mod compact;
mod counter;
mod range;
mod txn;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

pub use counter::fast_path_resource;
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::error::Error;
use crate::fdb::{Attempt, FdbDatabase, Read, Resolution, Tx, TxRunner, open_directory};
use crate::layout::{Layout, Meta, SCHEMA_VERSION};
use crate::rev::RevisionCodec;

pub const SCAN_BATCH: usize = 256;
pub const SCAN_CONCURRENCY: usize = 8;
pub const MAX_WRITE_TX_BYTES: usize = 8_388_608;
pub const MAX_TXN_REQUEST_BYTES: usize = 1_572_864;

#[derive(Debug, Clone)]
pub struct StoreOptions {
    pub directory: Vec<String>,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            directory: vec!["kubefoundation".to_string()],
        }
    }
}

pub struct Store {
    runner: TxRunner,
    layout: Layout,
    codec: RevisionCodec,
    cluster_id: u64,
    member_id: u64,
    max_response_bytes: usize,
    scan_permits: Semaphore,
}

pub struct Foundation {
    pub store: Store,
}

struct BootstrapInfo {
    layout: Layout,
    cluster_id: u64,
    member_id: i64,
    base: i64,
}

fn random_nonzero_u64() -> Result<u64, Error> {
    loop {
        let mut buf = [0u8; 8];
        getrandom::fill(&mut buf).map_err(|e| Error::Internal(format!("getrandom: {e}")))?;
        let v = u64::from_le_bytes(buf);
        if v != 0 {
            return Ok(v);
        }
    }
}

pub fn new_req_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).expect("getrandom cannot fail in practice");
    id
}

pub(crate) async fn read_meta(
    tx: &Tx<'_>,
    layout: &Layout,
    name: Meta,
    read: Read,
) -> Result<Option<i64>, Error> {
    let raw = tx.get(&layout.m_key(name), read).await?;
    raw.as_deref().map(Layout::decode_meta).transpose()
}

pub(crate) async fn read_meta_required(
    tx: &Tx<'_>,
    layout: &Layout,
    name: Meta,
    read: Read,
) -> Result<i64, Error> {
    read_meta(tx, layout, name, read)
        .await?
        .ok_or_else(|| Error::data_loss(&format!("missing {}", name.name()), b""))
}

async fn range_nonempty(tx: &Tx<'_>, bounds: (Vec<u8>, Vec<u8>)) -> Result<bool, Error> {
    Ok(!tx.range(bounds, Some(1), false).await?.is_empty())
}

impl Foundation {
    pub async fn open(config: &Config, db: FdbDatabase) -> Result<Self, Error> {
        let runner = TxRunner::new(db);
        let store =
            Store::bootstrap(runner, &StoreOptions::default(), config.max_response_bytes).await?;
        store.warn_if_version_space_low().await;
        Ok(Self { store })
    }
}

impl Store {
    pub async fn bootstrap(
        runner: TxRunner,
        options: &StoreOptions,
        max_response_bytes: usize,
    ) -> Result<Self, Error> {
        let info = runner
            .write(
                options.directory.clone(),
                |tx, dir_path| {
                    Box::pin(async move {
                        let prefix = open_directory(tx, dir_path.as_slice()).await?;
                        let layout = Layout::new(prefix);
                        bootstrap_attempt(tx, &layout).await
                    })
                },
                |_tx, _rv, _state| Box::pin(async { Ok(Resolution::NotCommitted) }),
            )
            .await?;
        Ok(Self {
            runner,
            codec: RevisionCodec::new(info.base),
            layout: info.layout,
            cluster_id: info.cluster_id,
            member_id: info.member_id.unsigned_abs(),
            max_response_bytes,
            scan_permits: Semaphore::new(SCAN_CONCURRENCY),
        })
    }

    async fn warn_if_version_space_low(&self) {
        let codec = self.codec;
        if let Ok(rv) = self.runner.read_version().await
            && let Ok(rev) = codec.read_upper(rv)
            && (i64::MAX as u128).saturating_sub(rev as u128) < (i64::MAX as u128) / 20
        {
            tracing::warn!(
                member_id = self.member_id,
                remaining = i64::MAX - rev,
                "revision space low"
            );
        }
    }

    pub fn member_id(&self) -> u64 {
        self.member_id
    }

    pub fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub fn codec(&self) -> RevisionCodec {
        self.codec
    }

    pub fn layout(&self) -> &Layout {
        &self.layout
    }
}

async fn bootstrap_attempt(tx: &Tx<'_>, layout: &Layout) -> Result<Attempt<BootstrapInfo>, Error> {
    let schema = read_meta(tx, layout, Meta::Schema, Read::Tracked).await?;
    match schema {
        Some(s) if s == SCHEMA_VERSION => {
            let base = read_meta_required(tx, layout, Meta::Base, Read::Snapshot).await?;
            let cluster_id =
                read_meta_required(tx, layout, Meta::ClusterId, Read::Snapshot).await?;
            read_meta_required(tx, layout, Meta::CompactRev, Read::Snapshot).await?;
            let seq = read_meta_required(tx, layout, Meta::MemberSeq, Read::Tracked).await?;
            let member_id = seq + 1;
            let mut writes = Vec::new();
            layout.set_meta(&mut writes, Meta::MemberSeq, member_id);
            tx.stage(&writes);
            let rv = tx.read_version().await?;
            let layout_owned = layout.clone();
            Ok(Attempt::Commit {
                attempt_read_version: rv,
                finish: Box::new(move |_| {
                    Ok(BootstrapInfo {
                        layout: layout_owned,
                        cluster_id: cluster_id as u64,
                        member_id,
                        base,
                    })
                }),
            })
        }
        None => {
            for bounds in [
                layout.l_range(b"", None),
                layout.v_range(b""),
                layout.c_all_range(),
            ] {
                if range_nonempty(tx, bounds).await? {
                    return Err(Error::data_loss("data exists without schema", b""));
                }
            }
            let rv = tx.read_version().await?;
            let cluster_id = random_nonzero_u64()?;
            let mut writes = Vec::new();
            layout.set_meta(&mut writes, Meta::Schema, SCHEMA_VERSION);
            layout.set_meta(&mut writes, Meta::Base, rv);
            layout.set_meta(&mut writes, Meta::CompactRev, 0);
            layout.set_meta(&mut writes, Meta::ClusterId, cluster_id as i64);
            layout.set_meta(&mut writes, Meta::MemberSeq, 1);
            tx.stage(&writes);
            let layout_owned = layout.clone();
            Ok(Attempt::Commit {
                attempt_read_version: rv,
                finish: Box::new(move |_| {
                    Ok(BootstrapInfo {
                        layout: layout_owned,
                        cluster_id,
                        member_id: 1,
                        base: rv,
                    })
                }),
            })
        }
        Some(other) => Err(Error::data_loss(
            "unknown schema version",
            &other.to_le_bytes(),
        )),
    }
}
