mod kv;
mod lease;
mod maintenance;
mod watch;

use kubefoundation_proto::etcdserverpb::ResponseHeader;
pub use kv::{KvService, to_cas, to_query};
pub use lease::LeaseService;
pub use maintenance::MaintenanceService;
pub use watch::WatchService;

#[derive(Clone, Copy)]
pub(crate) struct HeaderCtx {
    cluster_id: u64,
    member_id: u64,
    raft_term: u64,
}

impl HeaderCtx {
    pub(crate) fn new(cluster_id: u64, member_id: u64, raft_term: u64) -> Self {
        Self {
            cluster_id,
            member_id,
            raft_term,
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

    pub(crate) fn raft_term(self) -> u64 {
        self.raft_term
    }
}
