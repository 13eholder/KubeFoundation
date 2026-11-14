use bytes::Bytes;
use kubefoundation_proto::{etcdserverpb, mvccpb};

pub type KeyValue = mvccpb::KeyValue;
pub type Event = mvccpb::Event;
pub type EventType = mvccpb::event::EventType;
pub type WatchCreateRequest = etcdserverpb::WatchCreateRequest;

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
pub struct RangeResult {
    pub kvs: Vec<KeyValue>,
    pub more: bool,
    pub count: i64,
    pub revision: i64,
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
pub struct TxnOutcome {
    pub succeeded: bool,
    pub revision: i64,
    pub deleted: i64,
    pub kv: Option<KeyValue>,
}
