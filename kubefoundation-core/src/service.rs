mod kv;
mod lease;
mod maintenance;
mod watch;

pub use kv::{KvService, to_cas, to_query};
pub use lease::LeaseService;
pub use maintenance::MaintenanceService;
pub use watch::WatchService;

use kubefoundation_proto::etcdserverpb::ResponseHeader;

fn header(cluster_id: u64, member_id: u64, revision: i64) -> ResponseHeader {
    ResponseHeader {
        cluster_id,
        member_id,
        revision,
        raft_term: 1,
    }
}
