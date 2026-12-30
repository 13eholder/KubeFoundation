# Deployment, Configuration & Observability

English | [简体中文](../zh-CN/operations.md)

This guide covers KubeFoundation prerequisites, Active-Standby deployment topology, the complete TOML configuration reference, Admin HTTP probes, shutdown semantics, logging, Prometheus metrics, and capacity planning.

---

## 1. Prerequisites and Deployment Topology

### 1.1 Runtime Dependencies and CLI

- **FoundationDB**: Requires a FoundationDB `7.3.x` cluster, a matching `fdb-7_3` `libfdb_c` shared library on every host running KubeFoundation, and a valid `fdb.cluster` file.
- **Multi-cluster isolation**: A single FoundationDB cluster can host multiple logical KubeFoundation clusters, isolated by non-zero `u64` `cluster_id` root subspaces.
- **CLI usage**:
  ```bash
  kubefoundation --config <toml>
  kubefoundation --help
  kubefoundation --version
  ```

### 1.2 Active-Standby High-Availability Deployment

KubeFoundation operates in **single-leader Active-Standby** mode:

- Deploy **2 or more** identically configured instances sharing the same `cluster_id` and FoundationDB cluster.
- Only the active leader that has passed startup heartbeat confirmation and bound `listen.client` serves `200 OK` on `/readyz`. Standby instances do not bind the client gRPC port and return `503 Service Unavailable` on `/readyz`.
- Route `kube-apiserver`'s `--etcd-servers` traffic through a Layer-4 load balancer or Kubernetes Service gated by `GET /readyz` so traffic reaches only the ready leader and automatically follows failovers or rolling restarts.

---

## 2. TOML Configuration Reference

Configuration parsing uses strict mode (`#[serde(deny_unknown_fields)]`): any unrecognized field fails startup. Only `cluster_id`, `listen.client`, and `fdb.cluster_file` are required; all other sections default automatically.

### 2.1 Top-Level and `[listen]`

| Field | Type | Default | Constraints & Description |
| --- | --- | --- | --- |
| `cluster_id` | `u64` | Required | Must be `> 0`; isolates the FDB root subspace and populates etcd `ResponseHeader.cluster_id` |
| `listen.client` | `SocketAddr` | Required | etcd v3 gRPC listen address (e.g., `"0.0.0.0:2379"`); bound only after acquiring leadership |
| `listen.admin` | `SocketAddr` | `None` (disabled) | Optional Admin HTTP listen address (e.g., `"0.0.0.0:2381"`); must differ from `listen.client`; bound immediately on startup (including while standby) |

### 2.2 `[fdb]`

| Field | Type | Default | Constraints & Description |
| --- | --- | --- | --- |
| `cluster_file` | `String` | Required | Non-empty path to the FDB `fdb.cluster` file |
| `client_threads` | `usize` | `4` | Range `1..=1024`; number of FDB client network threads |
| `external_client_library` | `Option<String>` | `None` | Optional path to `libfdb_c`; must not be blank if set |
| `client_tmp_dir` | `Option<String>` | `None` | Optional FDB client temp directory; must not be blank if set |

### 2.3 `[election]`

| Field | Type | Default | Constraints & Description |
| --- | --- | --- | --- |
| `lease_ms` | `u64` | `15_000` | Heartbeat stall window (ms) after which standbys may campaign |
| `renew_interval_ms` | `u64` | `3_000` | Must be positive; leader heartbeat renewal interval (ms) |
| `self_fence_ms` | `u64` | `12_000` | Consecutive renewal failure limit (ms) triggering local self-fencing |

**Required timing invariants** (startup fails if violated):
- `renew_interval_ms < self_fence_ms < lease_ms`
- `lease_ms >= 3 * renew_interval_ms`

### 2.4 `[mvcc]`

| Field | Type | Default | Constraints & Description |
| --- | --- | --- | --- |
| `scan_batch` | `usize` | `1000` | Must be positive; rows fetched and hydrated per `SUB_LATEST` batch |
| `scan_concurrency` | `usize` | `128` | Must be positive; concurrent value/historical fetch limit during Range/List |
| `commit_cache_entries` | `usize` | `500_000` | Must be positive; entry capacity of `commit_hints` |
| `value_cache_bytes` | `usize` | `1_073_741_824` (1 GiB) | Must be positive; byte-weighted memory cap for `value_cache` |

### 2.5 `[compactor]`

| Field | Type | Default | Constraints & Description |
| --- | --- | --- | --- |
| `interval_ms` | `u64` | `300_000` (5 min) | Must be positive; background physical reclamation polling interval (ms) |
| `concurrency` | `usize` | `4` | Must be positive; concurrent sharded reclamation workers |
| `max_batches_per_sec` | `u32` | `100` | Must be positive; steady-state reclamation batch rate limit (bypassed when reclamation lags or during blocking `physical = true` catch-up) |

### 2.6 `[watch]`

| Field | Type | Default | Constraints & Description |
| --- | --- | --- | --- |
| `progress_interval_ms` | `u64` | `10_000` (10 s) | Must be positive; periodic `progress_notify` interval (ms) |
| `event_queue` | `usize` | `32` | Must be positive; per-stream outbound message queue depth |
| `publish_buffer_bytes` | `usize` | `134_217_728` (128 MiB) | Must be `>= 1 MiB`; `CommitTracker` pending publish buffer cap before triggering `BufferOffload` recovery |
| `recent_bytes` | `usize` | `536_870_912` (512 MiB) | Shared `PageRing` memory cap (`0` disables in-memory history retention so lagging watchers replay from FDB) |

### 2.7 `[server]`

| Field | Type | Default | Constraints & Description |
| --- | --- | --- | --- |
| `max_request_bytes` | `usize` | `1_572_864` (1.5 MiB) | Range `64 KiB..=4 MiB`; encoded `KV.Txn` payload limit (tonic decoding reserves an extra `512 KiB` framing overhead) |

### 2.8 Production Example

```toml
cluster_id = 1

[listen]
client = "0.0.0.0:2379"
admin = "0.0.0.0:2381"

[fdb]
cluster_file = "/etc/foundationdb/fdb.cluster"
client_threads = 4

[election]
lease_ms = 15000
renew_interval_ms = 3000
self_fence_ms = 12000

[mvcc]
scan_batch = 1000
scan_concurrency = 128
commit_cache_entries = 500000
value_cache_bytes = 1073741824

[compactor]
interval_ms = 300000
concurrency = 4
max_batches_per_sec = 100

[watch]
progress_interval_ms = 10000
event_queue = 32
publish_buffer_bytes = 134217728
recent_bytes = 536870912

[server]
max_request_bytes = 1572864
```

---

## 3. Admin Probes and Lifecycle Management

### 3.1 Admin HTTP Endpoints

When `listen.admin` is configured, the HTTP/1 server starts immediately before election completes (max `64` concurrent connections, `5s` header read timeout) and serves three read-only endpoints:

| Path | Semantics | Healthy Response | Unhealthy Response |
| --- | --- | --- | --- |
| `GET /healthz` | Liveness probe: performs a `1s`-bounded FDB no-op health check | `200 OK` (`ok`) | `503 Service Unavailable` (`unhealthy`) |
| `GET /readyz` | Readiness probe: ready only after winning election, passing startup renewal, and binding gRPC | `200 OK` (`ready`) | `503 Service Unavailable` (`not ready`) |
| `GET /metrics` | Prometheus text exposition (`text/plain; version=0.0.4`); background sampler refreshes FDB metrics every `2s` | `200 OK` | — |

### 3.2 Graceful Shutdown vs. Leadership-Loss Exit

- **On `SIGINT` / `SIGTERM` (graceful shutdown)**:
  1. Immediately flips `/readyz` to `503` and disconnects active Watch streams with `Unavailable("etcdserver: no leader")`;
  2. Keeps `publisher` and `renewer` running while draining in-flight unary RPCs for up to `5s`;
  3. Stops background workers and steps down (`leader_epoch.state = VACANT`), enabling standbys to take over immediately without waiting for `lease_ms`.
- **On runtime leadership loss or background task failure**:
  1. Immediately rejects new requests with `LeadershipLost` and flips `/readyz` to `503`;
  2. Drains for at most `250ms` and exits non-zero so the process supervisor (systemd / Kubernetes) restarts it into standby campaigning.

---

## 4. Logging and Prometheus Metrics

### 4.1 Structured Logging

- Logs are emitted as **JSON** to `stderr` (`tracing_subscriber::fmt().json()`).
- Expected RPC domain errors (such as `Compacted` or `LeaseNotFound`) are tracked via metrics rather than spamming logs; warnings and errors cover internal failures, transient FDB retries, election transitions, and shutdown events.
- Any key-related storage error logs only an 8-hex FNV-1a digest to prevent leaking sensitive Kubernetes keys.

### 4.2 Prometheus Metric Groups

All metrics share the `kubefoundation_` prefix (duration histograms use buckets from `0.5ms` to `10s`; byte histograms cover `64B` to `10MiB`):

| Group | Metrics | Operational Meaning |
| --- | --- | --- |
| **gRPC & CAS** | `grpc_requests_total`, `grpc_request_duration_seconds`, `txn_cas_total` | Request rate, latency, status distribution, and CAS success/conflict ratio |
| **FDB Transactions** | `tx_duration_seconds`, `tx_phase_duration_seconds`, `fdb_grv_duration_seconds`, `tx_attempts`, `tx_retries_total`, `tx_read_bytes`, `tx_written_bytes`, `tx_keys_fetched_total`, `tx_approx_size_bytes`, `tx_fdb_ops_total`, `fdb_client_main_thread_busyness` | Transaction latency, GetReadVersion latency, retry reasons, transaction byte size, and FDB client main-thread saturation |
| **Range & Caches** | `range_scans_total`, `range_scan_duration_seconds`, `range_splits_total`, `range_split_subranges_total`, `range_historical_reads_total`, `range_tombstones_total`, `value_cache_lookups_total`, `value_cache_bytes`, `commit_hint_prefetches_total`, `range_page_count_cache_lookups_total` | Scan latencies by mode, split fanout, cache hit rate, and speculative prefetch efficiency |
| **Storage & Compaction** | `storage_estimated_bytes`, `revision_current`, `revision_compacted`, `revision_reclaimed`, `compactor_lag_revisions`, `compactor_pacer_bypass`, `compactor_reclaimed_batches_total` | Logical compaction vs. physical reclamation progress and estimated cluster size |
| **Watch** | `watch_sessions_active`, `watchers_active`, `watch_head_revision`, `watch_compact_revision`, `watch_events_sent_total`, `watch_commit_to_publish_seconds`, `watch_barrier_total`, `watch_buffer_bytes`, `watch_buffer_lag_seconds`, `watch_recent_lookups_total`, `watch_recent_bytes`, `watch_recent_window_seconds`, `watch_change_log_bytes`, `watch_change_log_lookups_total`, `watch_sync_inflight`, `watch_lagged_resync_total`, `watch_sessions_killed_total` | Publish latency, in-memory ring coverage, lagging resync pressure, and barrier recovery counts |
| **Election & Leases** | `leader_is_leader`, `leader_epoch`, `leader_changes_total`, `leader_renew_duration_seconds`, `leader_lease_remaining_seconds`, `lessor_reaped_leases_total` | Leadership state, epoch transitions, renewal latency, remaining self-fence headroom, and lease reaping throughput |

### 4.3 Recommended Alerts

- **Election headroom**: Alert if `kubefoundation_leader_lease_remaining_seconds` on the active leader drops persistently below `self_fence_ms / 2`, or if `leader_changes_total` spikes—typically indicating FDB network jitter or overload.
- **FDB client saturation**: Alert if `kubefoundation_fdb_client_main_thread_busyness` stays above `0.8`; increase `[fdb].client_threads` (default `4`).
- **Watch recovery pressure**: Alert on sustained increases in `kubefoundation_watch_barrier_total` (especially `unknown_commit` or `buffer_offload`) or rising `watch_buffer_lag_seconds`; investigate FDB commit latency or raise `watch.publish_buffer_bytes`.
- **Compaction backlog**: Alert if `kubefoundation_compactor_lag_revisions` grows without converging; raise `compactor.max_batches_per_sec` or `compactor.concurrency`.

---

## 5. Capacity Planning and Cache Tuning

Based on large-scale Kubernetes benchmarks and cache ablation studies (see [Benchmarks & Cache Ablation](benchmarks.md#4-cache-ablation-studies)), **allocate memory first to KubeFoundation's frontend `value_cache` and resident `commit_hints`**, then right-size FoundationDB Storage Server `storage_cache` for write hot pages.

### 5.1 Active Working Set Estimation

Given target node count $N_{\text{node}}$, total Pod count $N_{\text{pod}}$, and per-object persisted size (base Pod Protobuf metadata is ~`2.6 KiB` plus annotations/spec extensions; each Node plus its Lease is $S_{\text{node}} \approx 8\text{ KiB}$), the core active working set is:

$$W_{\text{active}} \approx N_{\text{pod}} \times S_{\text{pod}} + N_{\text{node}} \times S_{\text{node}}$$

### 5.2 Frontend and Backend Cache Sizing Rules

| Setting | Recommended Sizing | Notes and Safety Floors |
| --- | --- | --- |
| `[mvcc].value_cache_bytes` | **`1.3x–1.5x` $W_{\text{active}}$** | Reserves headroom for rolling-update `maxSurge` overlap plus Endpoints / ReplicaSet / Deployment objects, keeping LIST and CAS prev-value hit rates at `99.9%+` and eliminating 97%+ of network reads to FDB. Under tight memory, `0.15x–0.4x` $W_{\text{active}}$ still intercepts hot prev-value reads (41%–60% FDB read reduction). |
| `[mvcc].commit_cache_entries` | **`1.5x–2x`** live key count | Only tens of bytes per entry (1.5M–2M entries for 1M Pods uses ~100+ MiB), turning cold/miss index+value lookups into 1 RTT concurrent prefetches. Keep resident. |
| FDB per-process `storage_cache` (Redwood) | **`1x–1.5x` $\frac{R \times W_{\text{active}}}{P}$** | Where $R$ is FDB replication factor and $P$ is total Storage Server processes. With reads absorbed by the frontend, backend cache only needs to cover 5s async flush hot pages and compaction, holding L1 write-commit hit rates at `93%–96%`. **Floor at `>= 1 GiB` (never `< 512 MiB`) when TLog and Storage share a disk** to prevent background random reads from starving TLog `fsync`. |
| `[fdb].client_threads` | Default `4` | Under high-QPS small-object workloads, increase if `kubefoundation_fdb_client_main_thread_busyness` stays above `0.8`. |

### 5.3 Reference Configurations

| Target Cluster Scale | Est. $W_{\text{active}}$ | `value_cache_bytes` | `commit_cache_entries` | FDB Per-Process `storage_cache` ($R=2, P=6$) |
| --- | --- | --- | --- | --- |
| 6,000 nodes · 120k Pods (20 KiB payload) | ~2.6 GiB | `4 GiB` | `500,000` | `1–2 GiB` (6–12 GiB across 6 processes) |
| 40,000 nodes · 800k Pods (20 KiB payload) | ~17.6 GiB | `24–28 GiB` | `1,600,000` | `6–8 GiB` (36–48 GiB across 6 processes) |
