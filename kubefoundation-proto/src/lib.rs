// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

//! Compiled vendored etcd v3.6.5 Protobuf and tonic gRPC definitions.
//!
//! Exposes the generated `authpb`, `etcdserverpb`, and `mvccpb` packages alongside
//! `prost::Message` for encoding-size checks in higher layers.

pub use prost::Message;

pub mod authpb {
    include!(concat!(env!("OUT_DIR"), "/authpb.rs"));
}
pub mod etcdserverpb {
    include!(concat!(env!("OUT_DIR"), "/etcdserverpb.rs"));
}
pub mod mvccpb {
    include!(concat!(env!("OUT_DIR"), "/mvccpb.rs"));
}
