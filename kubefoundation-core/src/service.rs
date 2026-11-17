mod kv;
mod lease;
mod maintenance;
mod watch;

use kubefoundation_proto::etcdserverpb::ResponseHeader;
pub use kv::{KvService, to_cas, to_query};
pub use lease::LeaseService;
pub use maintenance::MaintenanceService;
pub use watch::WatchService;

fn header(cluster_id: u64, member_id: u64, revision: i64, raft_term: u64) -> ResponseHeader {
    ResponseHeader {
        cluster_id,
        member_id,
        revision,
        raft_term,
    }
}
