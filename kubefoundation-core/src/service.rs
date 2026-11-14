mod kv;
mod lease;

pub use kv::{KvService, to_cas, to_query};
pub use lease::LeaseService;

use kubefoundation_proto::etcdserverpb::ResponseHeader;

use crate::Store;

fn header(store: &Store, revision: i64) -> ResponseHeader {
    ResponseHeader {
        cluster_id: store.cluster_id(),
        member_id: store.member_id(),
        revision,
        raft_term: 1,
    }
}
