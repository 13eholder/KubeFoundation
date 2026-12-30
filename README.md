# KubeFoundation

[![CI](https://github.com/13eholder/KubeFoundation/actions/workflows/ci.yml/badge.svg)](https://github.com/13eholder/KubeFoundation/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.96.1-orange.svg)](rust-toolchain.toml)

English | [简体中文](README.zh-CN.md)

A Rust-based, **FoundationDB 7.3**-backed **etcd-compatible storage backend** (**etcd alternative**) for large-scale **Kubernetes (K8s)** control planes, implementing the **etcd v3.6.5** protocol subset required by **Kubernetes v1.35.5** (`kube-apiserver`).

KubeFoundation maps `kube-apiserver`'s `etcd3` storage semantics directly onto FoundationDB distributed transactions, MVCC key spaces, and atomic versionstamps. FoundationDB handles multi-replica durability and horizontal scaling, while KubeFoundation stays a lean, active-standby stateless compute tier — verified up to **50,000 nodes / 1M Pods** on a 3-node local NVMe FoundationDB cluster.

> **Design & Engineering Column**: For project motivation, architectural trade-offs, implementation deep dives, and benchmarks, see the author's [Zhihu Column (Chinese)](https://www.zhihu.com/column/c_2112127246655923862) and [Personal Blog (Chinese)](https://13eholder.github.io/).

---

## Key Features

- **Linearizable KV and Single-Key CAS**: Implements `KV.Txn` and `KV.Range` (`Point` / `Count` / `List` / `Page`) over FoundationDB transactions with non-snapshot leader-fencing protection, plus an O(1) atomic prefix-counter fast path for `/registry/`.
- **Lossless Revision Mapping**: Bidirectionally encodes FDB 10-byte `CommitVersion` values and etcd 64-bit `revision` numbers without a separate global sequence service.
- **High-Throughput Watch with Storage Catch-Up**: Fans out live events through an in-memory ring buffer and replays lagging or reconnecting watchers from a globally ordered change log with range-coalesced caching, supporting `prev_kv` and periodic/manual `ProgressRequest`.
- **Active-Standby Election and Fencing**: Uses FDB metadata keys for leader campaigning, heartbeat renewal, self-fencing, and graceful step-down to prevent split-brain and enable fast failover.
- **Persistent Leases and Paced Physical Compaction**: Stores all lease expiry state in FDB (no in-memory lease table). `KV.Compact` supports both immediate logical advancement and blocking `physical = true` waits, with paced sharded background reclamation.
- **Cloud-Native Observability**: Structured JSON logging, Admin HTTP (`/healthz`, `/readyz`, `/metrics`), and Prometheus metric export.

## Explicit Non-Goals

KubeFoundation is scoped to the API subset actually used by Kubernetes `etcd3` and is **not** a general-purpose drop-in replacement for full etcd:

- **No standalone KV write RPCs**: Rejects `KV.Put` and `KV.DeleteRange`; all mutations go through `KV.Txn` (matching Kubernetes `etcd3` behavior).
- **No full Lease / Maintenance / Auth / Cluster management APIs**: Lease supports only auto-ID `LeaseGrant` (no `LeaseRevoke` / `LeaseKeepAlive`), and Maintenance supports only `Maintenance.Status`.
- **No inter-instance Raft replication**: Durability and consensus are delegated to FoundationDB; KubeFoundation instances coordinate solely via single-leader active-standby election.

---

## Benchmarks

### Kubernetes Cluster Scale

On the same 3-node local NVMe storage hardware, a **single KubeFoundation instance + 3-node FoundationDB** was compared against a **3-node upstream etcd v3.6.5** cluster. Tests ran the upstream Kubernetes v1.35.5 control plane with KWOK simulating large-scale nodes and Pods (20 Pods per node), executing full **large-scale scale-up** followed by **concurrent rolling updates** (pass criteria aligned with Kubernetes SLOs: non-LIST API P99 `< 1s`, LIST P99 `< 30s`, zero `5xx`/`429` errors):

| Pod Object Size | Upstream etcd v3.6.5 Limit | KubeFoundation Verified Limit | Key KubeFoundation Readings |
| --- | --- | --- | --- |
| **~6.6 KiB** (4 KiB payload) | 2,000 nodes / 40k Pods | **50,000 nodes / 1M Pods (25x)** | Peak write/delete API P99 `496 ms`, avg `5.6` CPU cores |
| **~22.6 KiB** (20 KiB payload) | `< 2,000` nodes (rollout failed) | **40,000 nodes / 800k Pods (> 20x)** | Peak write/delete API P99 `613 ms`, avg `6.1` CPU cores |

![Maximum Verified Kubernetes Cluster Scale](docs/assets/benchmark-k8s-scale-en.png)

At these scales, the storage tier still has substantial headroom; the scaling bottleneck has shifted to Kubernetes control-plane components and network bandwidth.

### Raw KV Mixed Read/Write Throughput

On the same 3-node local NVMe hardware, `etcd benchmark` compared raw KV performance (20% linearizable reads + 80% transactional writes, value sizes from `256 B` to `32 KiB`, up to 4,000 concurrent clients):

| Metric | Upstream etcd v3.6.5 | KubeFoundation |
| --- | --- | --- |
| **High-Concurrency Reliability** | Rejects writes under load (`4.25%` error rate) | **0 errors across ~100M requests** |
| **Zero-Error Peak Throughput** | `5.9k–29.4k QPS` | **`6.6k–34.6k QPS`** (`18%–31%` higher on small values; equal or higher across all sizes) |

![Zero-Error Peak QPS Comparison](docs/assets/benchmark-kv-peak-qps-en.png)

For full methodology, latency breakdowns, and cache ablation studies, see [Benchmarks & Cache Ablation](docs/en/benchmarks.md).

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

> Use `KV.Txn` (e.g., `etcdctl txn` or `kube-apiserver`) for writes; direct `KV.Put` and `KV.DeleteRange` calls are rejected by design.

---

## Documentation

- [Architecture & Core Mechanisms](docs/en/architecture.md): Layered design, revision mapping, 6-subspace FDB layout, election fencing, caching, retry semantics, and Read/Write/Watch/Reclaim pipelines
- [Protocol Compatibility & Boundaries](docs/en/protocol.md): etcd v3.6.5 API support/rejection matrix, Kubernetes `etcd3` semantic alignment, and known differences from upstream etcd
- [Deployment, Configuration & Observability](docs/en/operations.md): Full TOML reference, Admin HTTP probes, failover and graceful shutdown, Prometheus metrics, and capacity planning
- [Benchmarks & Cache Ablation](docs/en/benchmarks.md): Raw KV comparison, large-scale Kubernetes control-plane tests, latency breakdown, and frontend/backend cache ablation

---

## License

Licensed under the [Apache License 2.0](LICENSE).
