use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyValue {
    pub(crate) key: Bytes,
    pub(crate) create_revision: i64,
    pub(crate) mod_revision: i64,
    pub(crate) version: i64,
    pub(crate) value: Bytes,
    pub(crate) lease: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct RangeQuery {
    pub(crate) start: Bytes,
    pub(crate) end: Option<Bytes>,
    pub(crate) revision: i64,
    pub(crate) limit: i64,
    pub(crate) keys_only: bool,
    pub(crate) count_only: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct RangeResult {
    pub(crate) kvs: Vec<KeyValue>,
    pub(crate) more: bool,
    pub(crate) count: i64,
    pub(crate) revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Compare {
    Mod(i64),
    Version(i64),
}

#[derive(Debug, Clone)]
pub(crate) enum Mutation {
    Put { value: Bytes, lease: i64 },
    Delete,
}

#[derive(Debug, Clone)]
pub(crate) struct CasTxn {
    pub(crate) key: Bytes,
    pub(crate) compare: Compare,
    pub(crate) then: Mutation,
    pub(crate) get_on_failure: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct TxnOutcome {
    pub(crate) succeeded: bool,
    pub(crate) revision: i64,
    pub(crate) deleted: i64,
    pub(crate) kv: Option<KeyValue>,
}
