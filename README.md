# KubeFoundation

[![CI](https://github.com/13eholder/KubeFoundation/actions/workflows/ci.yml/badge.svg)](https://github.com/13eholder/KubeFoundation/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.96.1-orange.svg)](rust-toolchain.toml)

English | [简体中文](README.zh-CN.md)

A Rust implementation of the **etcd v3.6.5** protocol subset required by **Kubernetes v1.35.5**, backed by **FoundationDB 7.3** as its sole persistence and linearizable coordination layer.

KubeFoundation maps Kubernetes `apiserver`'s `etcd3` storage semantics directly onto FoundationDB distributed transactions, MVCC key spaces, and atomic versionstamps. FoundationDB handles multi-replica durability and horizontal scaling, while KubeFoundation stays a lean, active-standby stateless compute tier.

> **Design & Engineering Column**: For project motivation, architectural trade-offs, and implementation deep dives, see the author's [Zhihu Column (Chinese)](https://www.zhihu.com/column/c_2112127246655923862).

---

## Key Features

- **Linearizable KV and Single-Key CAS**: Implements `KV.Txn` and `KV.Range` (`Point` / `Count` / `List` / `Page`) over FoundationDB transactions with non-snapshot `LeaderFence` protection, plus an O(1) atomic prefix-counter fast path for `/registry/`.
- **Lossless Revision Mapping**: Bidirectionally encodes FDB 10-byte `CommitVersion` values and etcd 64-bit `revision` numbers without a separate global sequence service.
- **High-Throughput Watch with Storage Catch-Up**: Fans out live events through an in-memory ring buffer and replays lagging or reconnecting watchers from a globally ordered change log (`SUB_CHANGE`) with range-coalesced caching, supporting `prev_kv` and periodic/manual `ProgressRequest`.
- **Active-Standby Election and Fencing**: Uses FDB metadata keys for leader campaigning, heartbeat renewal, self-fencing, and graceful step-down to prevent split-brain and enable fast failover.
- **Persistent Leases and Paced Physical Compaction**: Stores all lease expiry state in FDB (no in-memory lease table). `KV.Compact` supports both immediate logical advancement and blocking `physical = true` waits, with paced sharded background reclamation.
- **Cloud-Native Observability**: Structured JSON logging, Admin HTTP (`/healthz`, `/readyz`, `/metrics`), and Prometheus metric export.

## Explicit Non-Goals

KubeFoundation is scoped to the API subset actually used by Kubernetes `etcd3` and is **not** a general-purpose drop-in replacement for full etcd:

- **No standalone KV write RPCs**: Rejects `KV.Put` and `KV.DeleteRange`; all mutations go through `KV.Txn` (matching Kubernetes `etcd3` behavior).
- **No full Lease / Maintenance / Auth / Cluster management APIs**: Lease supports only auto-ID `LeaseGrant` (no `LeaseRevoke` / `LeaseKeepAlive`), and Maintenance supports only `Maintenance.Status`.
- **No inter-instance Raft replication**: Durability and consensus are delegated to FoundationDB; KubeFoundation instances coordinate solely via single-leader active-standby election.

---

## Architecture

![KubeFoundation System Architecture](docs/assets/system-architecture.svg)

The workspace consists of three crates in a strict one-way dependency DAG:

| Crate | Responsibility |
| --- | --- |
| `kubefoundation-proto` | Compiles and exports vendored etcd v3.6.5 Protobuf / gRPC definitions |
| `kubefoundation-core` | FDB transaction driver, revision codec, 6-subspace layout, MVCC storage and caching, Watch engine, election fencing, lease reaper, physical compactor, metrics, and gRPC services |
| `kubefoundation` | CLI and daemon entrypoint: TOML config loading, JSON logging, Admin HTTP, election bootstrap, tonic gRPC serving, and graceful shutdown |

---

## Quick Start

### Prerequisites

- **Rust**: `1.96.1` (see [rust-toolchain.toml](rust-toolchain.toml), Edition 2024)
- **FoundationDB**: A 7.3.x cluster with a matching `fdb-7_3` `libfdb_c` shared library installed on the host

### Build

```bash
cargo build --release
```

The binary is produced at `target/release/kubefoundation`.

### Minimal Configuration

Create `kubefoundation.toml` (only the 3 fields below are required; all other sections carry defaults, and unknown fields are rejected):

```toml
cluster_id = 1

[listen]
client = "127.0.0.1:2379"
admin = "127.0.0.1:2381"

[fdb]
cluster_file = "/etc/foundationdb/fdb.cluster"
```

For local development, start a single-node in-memory FoundationDB instance (writes `var/fdb.cluster`):

```bash
./scripts/start-fdb.sh
```

### Run and Verify

```bash
./target/release/kubefoundation --config kubefoundation.toml
```

Once the instance acquires leadership and binds the gRPC listener, `/readyz` returns `200 OK`:

```bash
# Health and readiness probes
curl -sf http://127.0.0.1:2381/healthz
curl -sf http://127.0.0.1:2381/readyz

# Verify status and prefix count with etcdctl (v3.6.5)
etcdctl --endpoints=127.0.0.1:2379 endpoint status -w table
etcdctl --endpoints=127.0.0.1:2379 get /registry/ --prefix --count-only
```

> Use `KV.Txn` (e.g., `etcdctl txn` or Kubernetes `apiserver`) for writes; direct `KV.Put` and `KV.DeleteRange` calls are rejected by design.

---

## Documentation

- [Architecture & Core Mechanisms](docs/en/architecture.md): Layered design, revision mapping, 6-subspace FDB layout, election fencing, caching, retry semantics, and Read/Write/Watch/Reclaim pipelines
- [Protocol Compatibility & Boundaries](docs/en/protocol.md): etcd v3.6.5 API support/rejection matrix, Kubernetes `etcd3` semantic alignment, and known differences from upstream etcd
- [Deployment, Configuration & Observability](docs/en/operations.md): Full TOML reference, Admin HTTP probes, failover and graceful shutdown, and Prometheus metrics

---

## License

Licensed under the [Apache License 2.0](LICENSE).
