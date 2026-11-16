use bytes::Bytes;
use kubefoundation_proto::{etcdserverpb, mvccpb};

pub(crate) type KeyValue = mvccpb::KeyValue;
pub(crate) type Event = mvccpb::Event;
pub(crate) type EventType = mvccpb::event::EventType;
pub(crate) type WatchCreateRequest = etcdserverpb::WatchCreateRequest;

#[derive(Debug, Clone)]
pub struct RangeQuery {
    pub start: Bytes,
    pub end: Option<Bytes>,
    pub revision: i64,
    pub limit: i64,
    pub keys_only: bool,
    pub count_only: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct RangeResult {
    pub(crate) kvs: Vec<KeyValue>,
    pub(crate) more: bool,
    pub(crate) count: i64,
    pub(crate) revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Compare {
    Mod(i64),
    Version(i64),
}

#[derive(Debug, Clone)]
pub enum Mutation {
    Put { value: Bytes, lease: i64 },
    Delete,
}

#[derive(Debug, Clone)]
pub struct CasTxn {
    pub key: Bytes,
    pub compare: Compare,
    pub then: Mutation,
    pub get_on_failure: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct TxnOutcome {
    pub(crate) succeeded: bool,
    pub(crate) revision: i64,
    pub(crate) deleted: i64,
    pub(crate) kv: Option<KeyValue>,
}
