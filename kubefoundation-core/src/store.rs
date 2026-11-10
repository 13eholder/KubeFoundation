mod compact;
mod counter;
mod mutate;
mod range;
mod txn;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

use std::sync::Arc;

pub use counter::{FastPathRange, fast_path_resource, resource_of};
use foundationdb::directory::{Directory, DirectoryLayer, DirectoryOutput};
use foundationdb::options::StreamingMode;
use foundationdb::{Database, RangeOption, Transaction};
pub use mutate::{check_write_bytes, estimate_write_bytes};
pub use range::{RangeQuery, RangeResult};
use tokio::sync::Semaphore;
pub use txn::{CasTxn, Compare, Mutation, TxnOutcome};

use crate::config::Config;
use crate::error::Error;
use crate::fdb::{Attempt, Resolution, Step, TxRunner};
use crate::layout::{
    Layout, M_BASE, M_CLUSTER_ID, M_COMPACT_REV, M_MEMBER_SEQ, M_SCHEMA, SCHEMA_VERSION,
};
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
    scan_permits: Arc<Semaphore>,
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

pub(crate) async fn read_m(
    tx: &Transaction,
    layout: &Layout,
    name: &str,
) -> Result<Option<i64>, Error> {
    let raw = tx
        .get(&layout.m_key(name), true)
        .await
        .map_err(Error::from)?;
    match raw {
        None => Ok(None),
        Some(bytes) => {
            let b = bytes.to_vec();
            if b.len() != 8 {
                return Err(Error::data_loss("bad M value length", b""));
            }
            Ok(Some(i64::from_le_bytes(b[..8].try_into().unwrap())))
        }
    }
}

pub(crate) async fn read_m_tracked(
    tx: &Transaction,
    layout: &Layout,
    name: &str,
) -> Result<Option<i64>, Error> {
    let raw = tx
        .get(&layout.m_key(name), false)
        .await
        .map_err(Error::from)?;
    match raw {
        None => Ok(None),
        Some(bytes) => {
            let b = bytes.to_vec();
            if b.len() != 8 {
                return Err(Error::data_loss("bad M value length", b""));
            }
            Ok(Some(i64::from_le_bytes(b[..8].try_into().unwrap())))
        }
    }
}

async fn range_nonempty(tx: &Transaction, bounds: (Vec<u8>, Vec<u8>)) -> Result<bool, Error> {
    let opt = RangeOption {
        limit: Some(1),
        mode: StreamingMode::WantAll,
        ..RangeOption::from((bounds.0, bounds.1))
    };
    let values = tx.get_range(&opt, 1, true).await.map_err(Error::from)?;
    Ok(!values.is_empty())
}

impl Foundation {
    pub async fn open(config: &Config, db: Database) -> Result<Self, Error> {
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
        let dir_path = options.directory.clone();
        let info = runner
            .write(
                |tx| {
                    let dir_path = dir_path.clone();
                    Box::pin(async move {
                        let dir = DirectoryLayer::default()
                            .create_or_open(tx, &dir_path, None, None)
                            .await
                            .map_err(|e| Error::Internal(format!("fdb directory open: {e:?}")))?;
                        let prefix = match dir {
                            DirectoryOutput::DirectorySubspace(d) => d.bytes().to_vec(),
                            DirectoryOutput::DirectoryPartition(_) => {
                                return Err(Error::Internal(
                                    "directory partition unexpected".into(),
                                ));
                            }
                        };
                        let layout = Layout::new(prefix);
                        bootstrap_attempt(tx, &layout).await
                    })
                },
                |_tx, _rv| Box::pin(async { Ok(Resolution::NotCommitted) }),
            )
            .await?;
        Ok(Self {
            runner,
            codec: RevisionCodec::new(info.base),
            layout: info.layout,
            cluster_id: info.cluster_id,
            member_id: info.member_id.unsigned_abs(),
            max_response_bytes,
            scan_permits: Arc::new(Semaphore::new(SCAN_CONCURRENCY)),
        })
    }

    async fn warn_if_version_space_low(&self) {
        let codec = self.codec;
        let done = self
            .runner
            .read(|tx| {
                Box::pin(async move {
                    let rv = tx.get_read_version().await?;
                    Ok(Step::Done(rv))
                })
            })
            .await;
        if let Ok(rv) = done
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

    pub fn runner(&self) -> &TxRunner {
        &self.runner
    }

    pub fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    pub fn scan_permits(&self) -> &Arc<Semaphore> {
        &self.scan_permits
    }
}

async fn bootstrap_attempt(
    tx: &Transaction,
    layout: &Layout,
) -> Result<Attempt<BootstrapInfo>, Error> {
    let schema = read_m_tracked(tx, layout, M_SCHEMA).await?;
    match schema {
        Some(s) if s == SCHEMA_VERSION => {
            let base = read_m(tx, layout, M_BASE)
                .await?
                .ok_or_else(|| Error::data_loss("missing base", b""))?;
            let cluster_id = read_m(tx, layout, M_CLUSTER_ID)
                .await?
                .ok_or_else(|| Error::data_loss("missing cluster_id", b""))?;
            if read_m(tx, layout, M_COMPACT_REV).await?.is_none() {
                return Err(Error::data_loss("missing compact_rev", b""));
            }
            let seq = read_m_tracked(tx, layout, M_MEMBER_SEQ)
                .await?
                .ok_or_else(|| Error::data_loss("missing member_seq", b""))?;
            let member_id = seq + 1;
            tx.set(&layout.m_key(M_MEMBER_SEQ), &member_id.to_le_bytes());
            let rv = tx.get_read_version().await.map_err(Error::from)?;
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
            let rv = tx.get_read_version().await.map_err(Error::from)?;
            let cluster_id = random_nonzero_u64()?;
            tx.set(&layout.m_key(M_SCHEMA), &SCHEMA_VERSION.to_le_bytes());
            tx.set(&layout.m_key(M_BASE), &rv.to_le_bytes());
            tx.set(&layout.m_key(M_COMPACT_REV), &0i64.to_le_bytes());
            tx.set(&layout.m_key(M_CLUSTER_ID), &cluster_id.to_le_bytes());
            tx.set(&layout.m_key(M_MEMBER_SEQ), &1i64.to_le_bytes());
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
