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
pub use command::{CasTxn, Compare, Mutation, RangeQuery};
pub(crate) use command::{Event, EventType, KeyValue, RangeResult, TxnOutcome, WatchCreateRequest};
pub use config::Config;
pub use error::Error;
pub(crate) use fdb::{Fdb, MAX_ATTEMPTS, NOT_COMMITTED, TRANSACTION_TIMED_OUT, start as start_fdb};
pub(crate) use layout::{
    CHUNK_SIZE, ChangeRecord, KeyValueMeta, LatestRecord, Layout, LeaseRecord, Meta, OP_DELETE,
    OP_PUT, REGISTRY_PREFIX, REQUEST_RECEIPT_LEN, RequestKind, SCHEMA_VERSION, ValueHeader,
    change_bucket, continue_key, decode_i64, encode_i64, encode_u64, fnv1a32, resource_of,
};
pub(crate) use lessor::run as run_lessor;
pub(crate) use rev::{CommitVersion, RevisionCodec};
pub use service::{KvService, LeaseService, MaintenanceService, WatchService, to_cas, to_query};
pub use store::fast_path_resource;
pub(crate) use store::{Store, now_ms};
