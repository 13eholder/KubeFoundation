pub mod kv;
pub mod lease;

use kubefoundation_proto::etcdserverpb::ResponseHeader;

use crate::store::Store;

fn header(store: &Store, revision: i64) -> ResponseHeader {
    ResponseHeader {
        cluster_id: store.cluster_id(),
        member_id: store.member_id(),
        revision,
        raft_term: 1,
    }
}
