mod compact;
mod counter;
mod range;
mod txn;

#[cfg(all(test, feature = "fdb-tests"))]
#[path = "../tests/integrate/fdb.rs"]
mod fdb_tests;

use std::future::Future;

pub use counter::fast_path_resource;
use foundationdb::directory::{Directory, DirectoryError, DirectoryLayer, DirectoryOutput};
use foundationdb::tuple::hca::HcaError;
use foundationdb::{Database, FdbError, Transaction};
use tokio::sync::Semaphore;

use crate::error::{Error, TRANSACTION_TIMEOUT_CODE};
use crate::fdb::{FDB, MAX_ATTEMPTS, Read, Tx};
use crate::layout::{Layout, Meta, SCHEMA_VERSION};
use crate::rev::{CommitVersion, RevisionCodec};

pub const SCAN_BATCH: usize = 256;
pub const SCAN_CONCURRENCY: usize = 8;

struct Write<'a> {
    db: &'a FDB,
    attempts: usize,
    unknown: Option<(i64, bool)>,
}

async fn open_directory(tx: &Tx<'_>, path: &[String]) -> Result<Vec<u8>, Error> {
    let dir = DirectoryLayer::default()
        .create_or_open(tx.inner, path, None, None)
        .await
        .map_err(|e| match e {
            DirectoryError::FdbError(e) | DirectoryError::HcaError(HcaError::FdbError(e)) => {
                Error::from(e)
            }
            other => Error::Internal(format!("fdb directory open: {other:?}")),
        })?;

    match dir {
        DirectoryOutput::DirectorySubspace(d) => Ok(d.bytes().to_vec()),
        DirectoryOutput::DirectoryPartition(_) => {
            Err(Error::Internal("directory partition unexpected".into()))
        }
    }
}

impl Write<'_> {
    fn transaction(&mut self) -> Result<Transaction, Error> {
        loop {
            if self.attempts == MAX_ATTEMPTS {
                return Err(Error::CommitUnknown);
            }
            self.attempts += 1;
            match self.db.transaction().map_err(Error::from) {
                Err(Error::Fdb(e)) if e.is_maybe_committed() && self.attempts < MAX_ATTEMPTS => {}
                Err(_) if self.unknown.is_some() => return Err(Error::CommitUnknown),
                other => return other,
            }
        }
    }

    fn uncertain(&self) -> Option<i64> {
        self.unknown.map(|(read_version, _)| read_version)
    }

    fn not_found(&mut self) {
        if self.unknown.is_some_and(|(_, in_flight)| !in_flight) {
            self.unknown = None;
        }
    }

    fn complete<T>(&self, result: T) -> Result<T, Error> {
        if self.unknown.is_some() {
            Err(Error::CommitUnknown)
        } else {
            Ok(result)
        }
    }

    fn retry(&self, error: Error) -> Result<(), Error> {
        match error {
            Error::Fdb(e) if e.is_maybe_committed() && self.attempts < MAX_ATTEMPTS => Ok(()),
            _ if self.unknown.is_some() => Err(Error::CommitUnknown),
            e => Err(e),
        }
    }

    async fn commit(
        &mut self,
        tx: Transaction,
        read_version: i64,
    ) -> Result<Option<CommitVersion>, Error> {
        let versionstamp = tx.get_versionstamp();
        match tx.commit().await {
            Ok(_committed) => {
                let stamp = versionstamp.await.map_err(|_| Error::CommitUnknown)?;
                let vs10: [u8; 10] = stamp
                    .as_ref()
                    .try_into()
                    .map_err(|_| Error::CommitUnknown)?;
                Ok(Some(CommitVersion::from_vs10(&vs10)))
            }
            Err(e) if e.is_maybe_committed() => {
                let (previous, in_flight) = self.unknown.unwrap_or((read_version, false));
                self.unknown = Some((previous.min(read_version), in_flight || e.code() != 1021));
                if self.attempts == MAX_ATTEMPTS {
                    Err(Error::CommitUnknown)
                } else {
                    Ok(None)
                }
            }
            Err(e) if e.code() == TRANSACTION_TIMEOUT_CODE || self.unknown.is_some() => {
                Err(Error::CommitUnknown)
            }
            Err(e) => Err(Error::from(FdbError::from(e))),
        }
    }
}

async fn write<'a, T, Fut>(db: &'a FDB, f: impl FnOnce(Write<'a>) -> Fut) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>> + Send,
{
    f(Write {
        db,
        attempts: 0,
        unknown: None,
    })
    .await
}

#[derive(Debug, Clone)]
pub struct StoreOptions {
    pub directory: Vec<String>,
}

pub struct Store {
    runner: FDB,
    layout: Layout,
    codec: RevisionCodec,
    cluster_id: u64,
    member_id: u64,
    scan_permits: Semaphore,
}

struct BootstrapInfo {
    layout: Layout,
    cluster_id: u64,
    member_id: i64,
    base: i64,
}

struct BootstrapState {
    directory: Vec<String>,
    req_id: [u8; 16],
    layout: Option<Layout>,
    first_member_id: Option<i64>,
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

async fn resolve_bootstrap(
    tx: &Tx<'_>,
    state: &mut BootstrapState,
) -> Result<Option<BootstrapInfo>, Error> {
    let layout = Layout::new(open_directory(tx, &state.directory).await?);
    let marker = tx
        .get(&layout.m_key(Meta::MemberRequest), Read::Tracked)
        .await?;
    if let Some(member_id) = marker
        .as_deref()
        .map(|bytes| request_result(bytes, &state.req_id))
        .transpose()?
        .flatten()
    {
        let base = read_meta_required(tx, &layout, Meta::Base, Read::Snapshot).await?;
        let cluster_id = read_meta_required(tx, &layout, Meta::ClusterId, Read::Snapshot).await?;
        return Ok(Some(BootstrapInfo {
            layout,
            cluster_id: cluster_id as u64,
            member_id,
            base,
        }));
    }
    let seq = read_meta(tx, &layout, Meta::MemberSeq, Read::Tracked).await?;
    if seq
        .zip(state.first_member_id)
        .is_some_and(|(seq, id)| seq >= id)
    {
        return Err(Error::CommitUnknown);
    }
    state.layout = Some(layout);
    Ok(None)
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

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            directory: vec!["kubefoundation".to_string()],
        }
    }
}

impl Store {
    pub async fn open(db: Database) -> Result<Self, Error> {
        let store = Self::bootstrap(FDB::new(db), &StoreOptions::default()).await?;
        store.warn_if_version_space_low().await;
        Ok(store)
    }

    pub async fn bootstrap(runner: FDB, options: &StoreOptions) -> Result<Self, Error> {
        let info = write(&runner, |mut write| async move {
            let mut state = BootstrapState {
                directory: options.directory.clone(),
                req_id: new_req_id(),
                layout: None,
                first_member_id: None,
            };
            loop {
                let tx = write.transaction()?;
                let wrapped = Tx::new(&tx);
                if write.uncertain().is_some() {
                    match resolve_bootstrap(&wrapped, &mut state).await {
                        Ok(Some(info)) => return Ok(info),
                        Ok(None) => write.not_found(),
                        Err(e @ Error::DataLoss(_)) => return Err(e),
                        Err(e) => {
                            write.retry(e)?;
                            continue;
                        }
                    }
                }
                let result = async {
                    let layout = match state.layout.take() {
                        Some(layout) => layout,
                        None => Layout::new(open_directory(&wrapped, &state.directory).await?),
                    };
                    let (rv, info) = bootstrap_attempt(&wrapped, &layout).await?;
                    state.first_member_id = Some(
                        state
                            .first_member_id
                            .map_or(info.member_id, |id| id.min(info.member_id)),
                    );
                    tx.set(
                        &layout.m_key(Meta::MemberRequest),
                        &request_marker(&state.req_id, info.member_id),
                    );
                    Ok::<_, Error>((rv, info))
                }
                .await;
                let (rv, info) = match result {
                    Ok(result) => result,
                    Err(e) => {
                        write.retry(e)?;
                        continue;
                    }
                };
                if write.commit(tx, rv).await?.is_some() {
                    return Ok(info);
                }
            }
        })
        .await?;
        Ok(Self {
            runner,
            codec: RevisionCodec::new(info.base),
            layout: info.layout,
            cluster_id: info.cluster_id,
            member_id: info.member_id.unsigned_abs(),
            scan_permits: Semaphore::new(SCAN_CONCURRENCY),
        })
    }

    async fn warn_if_version_space_low(&self) {
        let Ok(rv) = self.runner.read_version().await else {
            return;
        };
        let rev = self.codec.read_upper(rv);
        if (i64::MAX as u128).saturating_sub(rev as u128) < (i64::MAX as u128) / 20 {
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
}

async fn bootstrap_attempt(tx: &Tx<'_>, layout: &Layout) -> Result<(i64, BootstrapInfo), Error> {
    let schema = read_meta(tx, layout, Meta::Schema, Read::Tracked).await?;
    match schema {
        Some(s) if s == SCHEMA_VERSION => {
            let base = read_meta_required(tx, layout, Meta::Base, Read::Snapshot).await?;
            let cluster_id =
                read_meta_required(tx, layout, Meta::ClusterId, Read::Snapshot).await?;
            read_meta_required(tx, layout, Meta::CompactRev, Read::Snapshot).await?;
            let seq = read_meta_required(tx, layout, Meta::MemberSeq, Read::Tracked).await?;
            let member_id = seq + 1;
            tx.inner.set(
                &layout.m_key(Meta::MemberSeq),
                &Layout::encode_meta(member_id),
            );
            let rv = tx.read_version().await?;
            Ok((
                rv,
                BootstrapInfo {
                    layout: layout.clone(),
                    cluster_id: cluster_id as u64,
                    member_id,
                    base,
                },
            ))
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
            for (name, value) in [
                (Meta::Schema, SCHEMA_VERSION),
                (Meta::Base, rv),
                (Meta::CompactRev, 0),
                (Meta::ClusterId, cluster_id as i64),
                (Meta::MemberSeq, 1),
            ] {
                tx.inner
                    .set(&layout.m_key(name), &Layout::encode_meta(value));
            }
            Ok((
                rv,
                BootstrapInfo {
                    layout: layout.clone(),
                    cluster_id,
                    member_id: 1,
                    base: rv,
                },
            ))
        }
        Some(other) => Err(Error::data_loss(
            "unknown schema version",
            &other.to_le_bytes(),
        )),
    }
}
