#![deny(unreachable_pub)]

mod backend;
mod command;
mod config;
mod error;
mod fdb;
mod layout;
mod lessor;
mod rev;
mod service;
mod store;
mod watcher;

pub use backend::Backend;
pub use command::{
    CasTxn, Compare, Event, EventType, KeyValue, Mutation, RangeQuery, RangeResult, TxnOutcome,
    WatchCreateRequest,
};
pub use config::Config;
pub use error::Error;
pub(crate) use fdb::{Fdb, MAX_ATTEMPTS, start as start_fdb};
pub use fdb::{KEY_OUTSIDE_LEGAL_RANGE, NOT_COMMITTED, TRANSACTION_TIMED_OUT, TRANSACTION_TOO_OLD};
pub use layout::{
    C_HEADER_LEN, CRecord, KeyValueMeta, L_RECORD_LEN, LEASE_RECORD_LEN, LRecord, Layout,
    LeaseRecord, OP_PUT, REQ_RECEIPT_LEN, ReqKind, V_HEADER_LEN, VHeader, c_bucket, continue_key,
    decode_i64, decode_u64, encode_i64, encode_u64, fnv1a32, resource_of,
};
pub(crate) use layout::{CHUNK_SIZE, Meta, OP_DELETE, REGISTRY_PREFIX, SCHEMA_VERSION};
pub(crate) use lessor::run as run_lessor;
pub use rev::{CommitVersion, RevisionCodec};
pub use service::{KvService, LeaseService, MaintenanceService, WatchService, to_cas, to_query};
pub use store::fast_path_resource;
pub(crate) use store::{Store, now_ms};
