# Benchmarks & Cache Ablation

English | [简体中文](../zh-CN/benchmarks.md)

This document summarizes KubeFoundation's empirical performance and bottleneck analysis across three benchmark suites: raw KV mixed read/write throughput (`etcd benchmark`), large-scale Kubernetes v1.35.5 control-plane load testing (Deploy + Steady + Rollout), and frontend/backend cache ablation studies.

> For full Grafana time-series charts and raw experiment logs, see the author's [Blog Post (Large-Scale K8s Benchmarks & Ablation, Chinese)](https://13eholder.github.io/2026/12/30/KubeFoundation-%E5%A4%A7%E8%A7%84%E6%A8%A1K8S%E8%B4%9F%E8%BD%BD%E5%8E%8B%E6%B5%8B%E4%B8%8E%E7%BC%93%E5%AD%98%E6%B6%88%E8%9E%8D%E5%88%86%E6%9E%90/), [etcd Baseline Benchmark Post (Chinese)](https://13eholder.github.io/2026/12/16/KubeFoundation-K8S%E8%B4%9F%E8%BD%BD%E4%B8%8B%E7%9A%84etcd%E6%80%A7%E8%83%BD%E6%B5%8B%E8%AF%95/), and [Zhihu Column (Chinese)](https://www.zhihu.com/column/c_2112127246655923862). For production cache sizing formulas, see [Deployment, Configuration & Observability](operations.md#5-capacity-planning-and-cache-tuning).

---

## 1. Test Environment and Pass Criteria

### 1.1 Hardware Topology

All benchmarks ran on the same 10 Gb/s full-duplex bare-metal cluster. Comparisons against upstream etcd v3.6.5 use the exact same 3 storage nodes and 3 local NVMe drives:

| Node Role | CPU & Memory | Storage & Network |
| --- | --- | --- |
| FoundationDB / etcd Storage × 3 | 2 × Intel Xeon Gold 5218R (40C/80T; one node is 5218 32C), 128 GiB DDR4 each | 1 × KIOXIA EXCERIA PRO 2TB NVMe (ext4) each; 10 Gb/s |
| KubeFoundation × 1 | Raw KV: 2 × Xeon 6520P (48C/96T), 256 GiB DDR5<br>K8s load: 2 × Xeon Gold 6554S (72C/144T), 512 GiB DDR5 | No local disk persistence; 10 Gb/s |
| `kube-apiserver` × 1 | 2 × Intel Xeon 6520P (48C/96T), 256 GiB DDR5 | Samsung 990 PRO 2TB; 10 Gb/s |
| Control Plane & Load Driver × 1 (KCM, Scheduler, scripts) | 2 × Intel Xeon Gold 5218R (40C/80T), 128 GiB DDR4 | KIOXIA EXCERIA PRO 2TB; 10 Gb/s |
| KWOK Simulated-Node Hosts × 2 (4 shards + Prometheus) | 2 × Intel Xeon Gold 5218R (40C/80T), 128 GiB DDR4 each | Local NVMe; 10 Gb/s |

FoundationDB runs as a 3-node `double`-replicated cluster with the `ssd-redwood-1` engine (2 storage processes and 1 log process per storage node).

### 1.2 Kubernetes Load Procedure and Pass Criteria

The Kubernetes control-plane suite runs upstream Kubernetes v1.35.5 components with KWOK simulating node heartbeats and Pod lifecycles (20 Pods per node; 1 Namespace and 1 Deployment of 2,000 replicas per 100 nodes):

- **Phases**: Two-wave scale-up (**Deploy**: first 10% at `500 pod/s`, remaining 90% at `2,250 pod/s`) → steady hold (**Steady**) → concurrent rolling update (**Rollout**: at ultra-large scale, 40% of Deployments roll with up to 30 concurrent Deployments, replacing 320k–400k Pods per run).
- **Pass Criteria** (aligned with SIG-Scalability 300s sliding-window SLOs):
  - Non-`LIST` verbs (`POST` / `PATCH` / `PUT` / `DELETE` / `GET`) 300s P99 `< 1s` throughout;
  - `LIST` 300s P99 `< 30s` throughout;
  - Zero HTTP `5xx` or `429` errors on workload objects.

---

## 2. Raw KV Mixed Read/Write Benchmark (`etcd benchmark`)

Workload: **20% linearizable point reads + 80% unconditional single-key transactional writes** over 200k uniformly random 64 B keys, across 7 value sizes (`256 B–32 KiB`) and 4 concurrency/connection levels (`500/100` to `4,000/800`). KubeFoundation uses `client_threads = 4`, 1M `commit_hints`, and `1 GiB value_cache`. Each point runs 3 trials (30s warmup + 60s measurement) and reports the median.

- **Reliability**: KubeFoundation completed all 84 runs (~**100M requests**) with **0 errors**. Under the same concurrency sweep, etcd failed 4.03M requests (**4.25%** error rate), 96.9% of which were `etcdserver: too many requests` triggered when unapplied Raft proposals exceeded 5,000.
- **Zero-Error Peak QPS**: Excluding etcd runs with errors, KubeFoundation matches or outperforms etcd at every value size, leading by **18%–31%** for `256 B–2 KiB` and **12%** for `32 KiB`.

| Value Size | KF Zero-Error Peak QPS | etcd Zero-Error Peak QPS | etcd Peak QPS (with errors) | Zero-Error Ratio |
| --- | --- | --- | --- | --- |
| `256 B` | 34,612 | 29,439 | 39,684 | **1.18x** |
| `1 KiB` | 33,043 | 25,589 | 34,354 | **1.29x** |
| `2 KiB` | 26,943 | 20,583 | 22,645 | **1.31x** |
| `4 KiB` | 19,810 | 18,868 | 21,276 | **1.05x** |
| `8 KiB` | 14,504 | 14,439 | 16,066 | **1.00x** |
| `16 KiB` | 11,693 | 11,097 | 12,258 | **1.05x** |
| `32 KiB` | 6,620 | 5,906 | 7,448 | **1.12x** |

![Zero-Error Peak QPS Comparison](../assets/benchmark-kv-peak-qps-en.png)

**Bottlenecks and Architectural Differences**:

- **Decoupled read/write pipelines**: etcd's linearizable read (`ReadIndex`) must wait for local bbolt to apply all preceding committed proposals, so write backlogs directly inflate read latency. FoundationDB decouples sequential TLog commits from asynchronous Redwood B-Tree flushes, keeping read P99 under half of etcd's at matched concurrency (e.g., `16 KiB @ 2,000` concurrency: `212 ms` vs `581 ms`).
- **Small values bound by FDB client threads**: At `256 B–1 KiB`, the 4 `client_threads` reach `93.5%–99.6%` busyness while 10 Gb/s NIC utilization is only ~10%; raising `[fdb].client_threads` unlocks further QPS.
- **Large values bound by NVMe write bandwidth**: At `4–32 KiB`, write queues on the 3 NVMe drives saturate and FDB Ratekeeper throttles intake; adding FDB storage nodes/disks scales write bandwidth horizontally.

---

## 3. Large-Scale Kubernetes Control-Plane Benchmarks

### 3.1 Verified Scale vs. Upstream etcd

Verified cluster scale passing both Deploy and Rollout SLOs on the same 3 local NVMe storage nodes:

| Extra Pod Payload | Upstream etcd v3.6.5 Limit | KubeFoundation Verified Limit | Scale Factor |
| --- | --- | --- | --- |
| `4 KiB` (~6.6 KiB full Pod) | 2,000 nodes / 40k Pods | **50,000 nodes / 1,000k Pods** | **25x** |
| `20 KiB` (~22.6 KiB full Pod) | `< 2,000` nodes (Rollout failed) | **40,000 nodes / 800k Pods** | **> 20x** |

![Maximum Verified Kubernetes Cluster Scale](../assets/benchmark-k8s-scale-en.png)

Summary of representative extreme runs across the Deploy–Rollout window (zero `5xx` / `429` errors across all runs):

| Scale · Payload | Duration | Lease Renew (req/s) | Peak req/s (5s) | Slowest Non-LIST (300s) | LIST (300s) | KF Avg CPU | KF Peak RSS | Peak FDB Thread Busyness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `50,000 · 4 KiB` | 9h 35m | 4,885 | 11,529 | `DELETE` 496 ms | 3,970 ms | 5.6 cores | 15.3 GiB | 0.55 |
| `40,000 · 20 KiB` | 7h 23m | 3,912 | 8,574 | `PATCH` 613 ms | 2,985 ms | 6.1 cores | 35.8 GiB | 0.57 |
| `6,000 · 50 KiB` (wave 2 `900 pod/s`) | 56m | 587 | 3,528 | `DELETE` 709 ms | 772 ms | 2.9 cores | 23.7 GiB | 0.56 |

### 3.2 Latency Breakdown, Watch Behavior, and Bottleneck Shift

![Foreground Transaction P99 Comparison (50k·4 KiB vs 40k·20 KiB)](../assets/benchmark-k8s-tx-p99.png)

- **Storage accounts for only 30%–40% of end-to-end latency**: In both `50k·4 KiB` and `40k·20 KiB` runs, KubeFoundation internal `range` P99 averaged `79 ms` (peak `107–132 ms`) and `txn_cas` P99 averaged `109–121 ms` (peak `209–218 ms`). The remaining latency up to `496–613 ms` came from `kube-apiserver` APF queuing (peak `61–98 ms`), gRPC serialization, admission, and two-phase Pod deletion.
- **Stable Watch fan-out**: Across nearly 17 combined hours (3,700–4,000 events/s average, 6,588/s peak), Watch publish P99 averaged `37.9 ms` and `32.8 ms` (peak `183–189 ms`), with **0** `watch_barrier` recovery triggers.
- **Minimal FDB read passthrough**: `value_cache` hit rates reached **99.99%**, limiting total FDB reads over the full 11.5h / 9.4h runs to `65.9 GiB` and `51.6 GiB` with zero FDB Ratekeeper saturation.
- **Bottleneck shifted out of storage**:
  - At `4 KiB / 20 KiB` ultra-large scale, `kube-scheduler` binding peaked at `123–138 ops/s`, and at `40k·20 KiB`, KCM and Scheduler RSS reached `44.3 GiB` and `44.1 GiB` respectively (each exceeding KubeFoundation's `35.8 GiB`). Scaling further is bounded by control-plane throughput and memory.
  - At `50 KiB` (~52.6 KiB full Pod) and `2,250 pod/s` over 4,000 nodes, `kube-apiserver`'s Watch fan-out plus storage writes saturated its single 10 Gb/s NIC egress (~`1,000 MB/s` 5s average, hitting `1,250 MB/s` bursts), while KubeFoundation averaged only `2.6` CPU cores (peak FDB thread busyness `0.36`).

---

## 4. Cache Ablation Studies

All ablation experiments ran at **6,000 nodes / 120k Pods (20 KiB payload)** with 100% rolling updates (active working set ~`2.6 GiB`), evaluating frontend `commit_hints`, `value_cache`, and backend FDB Redwood `storage_cache`.

### 4.1 Frontend `commit_hints` and `value_cache`

With backend FDB `storage_cache` fixed at `4 GiB` per storage process (6 processes total):

| Configuration | `commit_hints` | `value_cache` | `value_cache` Hit Rate | `commit_hints` Prefetch Hits | Total FDB Reads | 5s API P99 (Deploy / Rollout) | `txn_cas` P99 Med / Peak (5s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Both off | Off | Off | 0.00% | 46 | 66.9 GiB | 379 / 333 ms | 40.0 / 127.6 ms |
| `commit_hints` only | 500k | Off | 0.14% | 4.42M (99.99%) | 66.9 GiB | 306 / 332 ms | 40.6 / 96.3 ms |
| `value_cache 256 MiB` | 500k | 256 MiB | 80.18% | 1.19M (100%) | 39.5 GiB | 322 / 349 ms | 38.9 / 98.8 ms |
| `value_cache 1 GiB` | 500k | 1 GiB | 88.67% | 0.70M (100%) | 27.1 GiB | 318 / 399 ms | 38.4 / 94.0 ms |
| `value_cache 4 GiB` | 500k | 4 GiB | 99.98% | 0 | **1.77 GiB** | 317 / 373 ms | 35.4 / 97.5 ms |

![Frontend Cache Ablation: txn_cas FDB Read Rate](../assets/benchmark-ablation-kf-cache.png)

- **`commit_hints` (low-memory tail-latency reduction)**: Does not reduce total bytes read from FDB, but merges the two-hop serial `SUB_LATEST` → `SUB_VALUE` lookup into a **single 1 RTT concurrent prefetch**, cutting peak 5s `txn_cas` P99 from `127.6 ms` to `96.3 ms` and reducing `> 100 ms` slow writes during Deploy by **56.9%** at tens of MiB of RAM.
- **`value_cache` (bandwidth savings and fast LIST)**: Even 10% of the working set (`256 MiB`) eliminates 41% of FDB reads; covering the full working set (`4 GiB`) cuts total FDB reads by **97.4%** (`66.9 GiB → 1.77 GiB`), lowers server-side paginated `LIST` scan P99 from `953 ms` to `225 ms` (mean `76.8 ms → 14.8 ms`), and reduces peak FDB client thread busyness from `0.61` to `0.48`.

### 4.2 Backend FDB Redwood `storage_cache`

With frontend `value_cache` fixed at `4 GiB`, varying per-process `storage_cache` across the 6 FDB storage processes from `256 MiB` to `2 GiB`:

| Per-Process `storage_cache` | L1 Write-Commit Hit Rate | Total Pages Written (6 procs) | Total Pages Read (6 procs) | 3-Disk Read IOPS Avg / Peak | Full-Run `txn_cas` P99 | Full-Run `compact_reclaim` P99 |
| --- | --- | --- | --- | --- | --- | --- |
| `256 MiB` | 68.3% | 49.3M | 36.7M | 12.1k / 59.1k | 50.6 ms | 216.0 ms |
| `512 MiB` | 87.7% | 49.9M | 24.9M | 7.4k / 38.5k | 44.5 ms | 151.9 ms |
| `1 GiB` | 93.5% | 49.6M | 17.6M | 5.4k / 30.8k | 49.8 ms | 121.0 ms |
| `2 GiB` | 96.1% | 49.1M | 13.8M | 4.2k / 29.5k | 50.2 ms | 99.2 ms |

![Backend FDB Redwood storage_cache Ablation](../assets/benchmark-ablation-fdb-cache.png)

- **Prioritize frontend cache, right-size backend cache**: Once frontend `value_cache` absorbs read traffic, backend `storage_cache` primarily avoids read-modify-write disk amplification during Redwood B-Tree flushes and speeds up historical `compact_reclaim`. Moving from `256 MiB` to `1–2 GiB` cuts page reads by over 60% while reducing total storage-process cache from `24 GiB` to `6–12 GiB` (saving over half of storage-node RAM).
- **Co-located disk floor**: When TLog and Storage Server share one NVMe drive, avoid dropping `storage_cache` to `256 MiB`—`59.1k IOPS` of background random reads competes with TLog `fsync` and triggers `TLogQueueCommitSlow`. For sizing formulas, see [operations.md#5-capacity-planning-and-cache-tuning](operations.md#5-capacity-planning-and-cache-tuning).
