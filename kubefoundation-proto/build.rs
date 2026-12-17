// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::env;
use std::path::PathBuf;

use anyhow::Context;

fn main() -> anyhow::Result<()> {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let proto_root = manifest_dir.join("protos");
    let protoc_include = protoc_bin_vendored::include_path()?;
    let protoc = protoc_bin_vendored::protoc_bin_path()?;

    unsafe {
        env::set_var("PROTOC", &protoc);
    }
    println!("cargo:rerun-if-changed={}", proto_root.display());

    let files = [
        proto_root.join("etcd/api/etcdserverpb/rpc.proto"),
        proto_root.join("etcd/api/mvccpb/kv.proto"),
        proto_root.join("etcd/api/authpb/auth.proto"),
    ];
    let includes = vec![proto_root, protoc_include];

    tonic_prost_build::configure()
        .bytes(".etcdserverpb")
        .bytes(".mvccpb")
        .bytes(".authpb")
        .compile_protos(&files, &includes)
        .context("编译 etcd proto 失败")?;

    Ok(())
}
