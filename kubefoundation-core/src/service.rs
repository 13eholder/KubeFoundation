mod error;
mod kv;
mod lease;
mod maintenance;
mod watch;

use error::{into_status, to_status};
use kubefoundation_proto::etcdserverpb::ResponseHeader;
use kubefoundation_proto::mvccpb;
pub use kv::KvService;
pub use lease::LeaseService;
pub use maintenance::MaintenanceService;
pub use watch::WatchService;

use crate::command::KeyValue;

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

    pub(crate) fn member_id(self) -> u64 {
        self.member_id
    }

    pub(crate) fn raft_term(self) -> u64 {
        self.raft_term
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
