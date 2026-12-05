mod error;
mod kv;
mod lease;
mod maintenance;
mod watch;

use error::into_status;
use kubefoundation_proto::etcdserverpb::ResponseHeader;
use kubefoundation_proto::mvccpb;
pub use kv::KvService;
pub use lease::LeaseService;
pub use maintenance::MaintenanceService;
pub use watch::WatchService;

use crate::Error;
use crate::command::KeyValue;

pub(super) const MAX_KEY_BYTES: usize = 8192;

pub(super) fn encoded_key_len(bytes: &[u8]) -> usize {
    let nul_bytes = bytes.iter().filter(|&&b| b == 0).count();
    bytes.len().saturating_add(nul_bytes)
}

pub(super) fn check_key_len(key: &[u8]) -> Result<(), Error> {
    if encoded_key_len(key) > MAX_KEY_BYTES {
        return Err(Error::Invalid("key is too large"));
    }
    Ok(())
}

pub(super) fn check_bound_len(bound: &[u8]) -> Result<(), Error> {
    if encoded_key_len(bound) > MAX_KEY_BYTES + 2 {
        return Err(Error::Invalid("key is too large"));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct HeaderCtx {
    cluster_id: u64,
    member_id: u64,
    raft_term: u64,
}

impl HeaderCtx {
    pub(crate) fn new(cluster_id: u64, epoch: u64) -> Self {
        Self {
            cluster_id,
            member_id: epoch,
            raft_term: epoch,
        }
    }

    pub(crate) fn header(self, revision: i64) -> ResponseHeader {
        ResponseHeader {
            cluster_id: self.cluster_id,
            member_id: self.member_id,
            revision,
            raft_term: self.raft_term,
        }
    }
}

pub(super) fn into_proto_kv(kv: KeyValue) -> mvccpb::KeyValue {
    mvccpb::KeyValue {
        key: kv.key,
        create_revision: kv.create_revision,
        mod_revision: kv.mod_revision,
        version: kv.version,
        value: kv.value,
        lease: kv.lease,
    }
}

#[cfg(test)]
#[path = "../tests/unit/error.rs"]
mod error_tests;

#[cfg(test)]
#[path = "../tests/unit/service.rs"]
mod service_tests;
