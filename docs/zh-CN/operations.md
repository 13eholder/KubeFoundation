# 部署、配置与可观测性

[English](../en/operations.md) | 简体中文

本文介绍 KubeFoundation 的运行前提、Active-Standby 部署拓扑、完整 TOML 配置参考、Admin HTTP 探针、优雅停机行为、日志与 Prometheus 指标以及前后端容量规划。

---

## 1. 运行前提与部署拓扑

### 1.1 环境依赖与 CLI

- **FoundationDB**：需部署兼容 `7.3.x` 的 FoundationDB 集群，并在运行 KubeFoundation 的节点上安装匹配 `fdb-7_3` 的 `libfdb_c` 动态库与有效的 `fdb.cluster` 文件。
- **多集群隔离**：同一 FoundationDB 集群可承载多个逻辑 KubeFoundation 实例组，通过配置项 `cluster_id`（非零 `u64`）划分独立根子空间。
- **命令行用法**：
  ```bash
  kubefoundation --config <toml>
  kubefoundation --help
  kubefoundation --version
  ```

### 1.2 Active-Standby 高可用部署

KubeFoundation 采用**单 Leader Active-Standby** 模式：

- 推荐为同一 `cluster_id` 部署 **2 个或以上**配置一致的实例（共享同一 `cluster_id` 与 FDB 集群）。
- 只有当前赢得选主并完成首次心跳确认、成功绑定 `listen.client` 的实例会将 `/readyz` 置为 `200 OK`；备节点不监听客户端 gRPC 端口且 `/readyz` 返回 `503 Service Unavailable`。
- 建议通过四层负载均衡器或 Kubernetes Service（以 `GET /readyz` 作为就绪探针）将 `kube-apiserver` 的 `--etcd-servers` 流量仅路由至就绪的活跃 Leader；故障切换或滚动重启时，备节点接管并就绪后流量自动切入。

---

## 2. TOML 配置参考

配置文件启用严格模式（`#[serde(deny_unknown_fields)]`），任何未知字段均会导致启动失败。仅 `cluster_id`、`listen.client` 与 `fdb.cluster_file` 为必填，其余分段均可省略并使用默认值。

### 2.1 顶层与 `[listen]`

| 配置项 | 类型 | 默认值 | 校验约束与说明 |
| --- | --- | --- | --- |
| `cluster_id` | `u64` | 必填 | 须大于 `0`；用于隔离 FDB 根子空间及填充 etcd `ResponseHeader.cluster_id` |
| `listen.client` | `SocketAddr` | 必填 | etcd v3 gRPC 监听地址（如 `"0.0.0.0:2379"`）；仅在赢得选主后绑定 |
| `listen.admin` | `SocketAddr` | `None`（不启用） | 可选 Admin HTTP 地址（如 `"0.0.0.0:2381"`）；若配置则不得与 `listen.client` 相同，启动后即绑定（含备节点期） |

### 2.2 `[fdb]`

| 配置项 | 类型 | 默认值 | 校验约束与说明 |
| --- | --- | --- | --- |
| `cluster_file` | `String` | 必填 | 非空字符串；FDB `fdb.cluster` 路径 |
| `client_threads` | `usize` | `4` | 范围 `1..=1024`；FDB 客户端网络线程数 |
| `external_client_library` | `Option<String>` | `None` | 可选外部 `libfdb_c` 路径；若设置不得为空白字符串 |
| `client_tmp_dir` | `Option<String>` | `None` | 可选 FDB 客户端临时目录；若设置不得为空白字符串 |

### 2.3 `[election]`

| 配置项 | 类型 | 默认值 | 校验约束与说明 |
| --- | --- | --- | --- |
| `lease_ms` | `u64` | `15_000` | 备节点判定主节点心跳失活的租约窗口（ms） |
| `renew_interval_ms` | `u64` | `3_000` | 须为正数；Leader 心跳续期间隔（ms） |
| `self_fence_ms` | `u64` | `12_000` | Leader 连续续期失败触发本地自隔离的上限（ms） |

**强制时序约束**（不满足则拒绝启动）：
- `renew_interval_ms < self_fence_ms < lease_ms`
- `lease_ms >= 3 * renew_interval_ms`

### 2.4 `[mvcc]`

| 配置项 | 类型 | 默认值 | 校验约束与说明 |
| --- | --- | --- | --- |
| `scan_batch` | `usize` | `1000` | 须为正数；单批 `SUB_LATEST` 扫描与分组解析行数 |
| `scan_concurrency` | `usize` | `128` | 须为正数；Range/List 并发读值与历史回读并发度 |
| `commit_cache_entries` | `usize` | `500_000` | 须为正数；`commit_hints` 版本提示缓存容量（条目数） |
| `value_cache_bytes` | `usize` | `1_073_741_824`（1 GiB） | 须为正数；`value_cache` 按字节权重计量的内存上限 |

### 2.5 `[compactor]`

| 配置项 | 类型 | 默认值 | 校验约束与说明 |
| --- | --- | --- | --- |
| `interval_ms` | `u64` | `300_000`（5 min） | 须为正数；后台物理回收周期扫描间隔（ms） |
| `concurrency` | `usize` | `4` | 须为正数；物理回收并发分片 worker 数 |
| `max_batches_per_sec` | `u32` | `100` | 须为正数；常规后台物理回收令牌桶速率上限（`physical = true` 阻塞等待期间会按需旁路限速） |

### 2.6 `[watch]`

| 配置项 | 类型 | 默认值 | 校验约束与说明 |
| --- | --- | --- | --- |
| `progress_interval_ms` | `u64` | `10_000`（10 s） | 须为正数；`progress_notify` 周期水位推送间隔（ms） |
| `event_queue` | `usize` | `32` | 须为正数；单条 Watch 流的输出消息队列深度 |
| `publish_buffer_bytes` | `usize` | `134_217_728`（128 MiB） | 须 `>= 1 MiB`；`CommitTracker` 内存待发布缓冲上限，超限触发 `BufferOffload` 回读恢复 |
| `recent_bytes` | `usize` | `536_870_912`（512 MiB） | `PageRing` 共享内存环形缓冲容量上限（设为 `0` 表示禁用内存历史环，滞后订阅直接回读 FDB） |

### 2.7 `[server]`

| 配置项 | 类型 | 默认值 | 校验约束与说明 |
| --- | --- | --- | --- |
| `max_request_bytes` | `usize` | `1_572_864`（1.5 MiB） | 范围 `64 KiB..=4 MiB`；单个 `KV.Txn` 编码体上限（gRPC 传输层解码上限自动在此基础上预留 `512 KiB` 帧开销） |

### 2.8 生产配置示例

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

## 3. Admin 探针与生命周期管理

### 3.1 Admin HTTP 接口

启用 `listen.admin` 后，Admin HTTP 服务器在进程启动进入选主前即开始监听（单实例并发连接上限 `64`，请求头读超时 `5s`），提供三个只读端点：

| 路径 | 语义 | 正常响应 | 异常响应 |
| --- | --- | --- | --- |
| `GET /healthz` | 存活探针：对 FDB 执行超时 `1s` 的轻量健康探测 | `200 OK`（`ok`） | `503 Service Unavailable`（`unhealthy`） |
| `GET /readyz` | 就绪探针：仅当赢得选主、完成启动自确认并绑定 gRPC 监听后为真 | `200 OK`（`ready`） | `503 Service Unavailable`（`not ready`） |
| `GET /metrics` | Prometheus 文本指标导出（`text/plain; version=0.0.4`），后台每 `2s` 刷新 FDB 客户端指标与直方图维护 | `200 OK` | — |

### 3.2 优雅停机与失主退出

- **收到 `SIGINT` / `SIGTERM`（优雅停机）**：
  1. 立即将 `/readyz` 置为 `503`（摘除新流量），并向所有存量 Watch 流发送 `Unavailable("etcdserver: no leader")` 主动断流；
  2. 保持 `publisher` 与 `renewer` 运行，最长等待 `5s` 排空在途 Unary RPC；
  3. 停止后台任务并执行 `step_down`（将 FDB `leader_epoch.state` 写为 `VACANT`），让备节点无需等待完整 `lease_ms` 即可秒级接管。
- **运行期失主或后台任务异常**：
  1. 立即广播 `LeadershipLost` 拒绝新读写并将 `/readyz` 置为 `503`；
  2. 仅等待 `250ms` 快速排空后退出进程（返回非零退出码），由进程管理器（systemd / Kubernetes）拉起重新参与备节点竞选。

---

## 4. 日志与 Prometheus 指标

### 4.1 结构化日志

- 进程统一向 `stderr` 输出 **JSON 格式**日志（`tracing_subscriber::fmt().json()`）。
- 常规 RPC 业务错误（如 `Compacted`、`LeaseNotFound`）不刷屏打日志，交由指标统计；仅内部异常、FDB 瞬态重试、选主与停机事件输出结构化告警/信息日志。
- 涉及存储异常的日志与错误均对 key 做 FNV-1a 32-bit 哈希脱敏，不泄露 Kubernetes Secret 等原始键名。

### 4.2 Prometheus 指标分组

全部指标均以 `kubefoundation_` 为前缀（时间单位直方图桶覆盖 `0.5ms..10s`，字节桶覆盖 `64B..10MiB`）：

| 分组 | 核心指标 | 关键含义与运维关注点 |
| --- | --- | --- |
| **gRPC 与 CAS** | `grpc_requests_total`、`grpc_request_duration_seconds`、`txn_cas_total` | 按 RPC 与状态码观测请求量、延迟与 CAS 成功/冲突比 |
| **FDB 事务** | `tx_duration_seconds`、`tx_phase_duration_seconds`、`fdb_grv_duration_seconds`、`tx_attempts`、`tx_retries_total`、`tx_read_bytes`、`tx_written_bytes`、`tx_keys_fetched_total`、`tx_approx_size_bytes`、`tx_fdb_ops_total`、`fdb_client_main_thread_busyness` | 观测 FDB 事务延迟、GRV（GetReadVersion）延迟、重试原因、事务字节大小及 FDB 客户端主线程繁忙度 |
| **Range 与缓存** | `range_scans_total`、`range_scan_duration_seconds`、`range_splits_total`、`range_split_subranges_total`、`range_historical_reads_total`、`range_tombstones_total`、`value_cache_lookups_total`、`value_cache_bytes`、`commit_hint_prefetches_total`、`range_page_count_cache_lookups_total` | 评估点查/分页/全量扫描耗时、缓存命中率与投机预取效率 |
| **存储与压缩** | `storage_estimated_bytes`、`revision_current`、`revision_compacted`、`revision_reclaimed`、`compactor_lag_revisions`、`compactor_pacer_bypass`、`compactor_reclaimed_batches_total` | 监控逻辑压缩水位与物理回收滞后量，防止历史版本长期堆积 |
| **Watch** | `watch_sessions_active`、`watchers_active`、`watch_head_revision`、`watch_compact_revision`、`watch_events_sent_total`、`watch_commit_to_publish_seconds`、`watch_barrier_total`、`watch_buffer_bytes`、`watch_buffer_lag_seconds`、`watch_recent_lookups_total`、`watch_recent_bytes`、`watch_recent_window_seconds`、`watch_change_log_bytes`、`watch_change_log_lookups_total`、`watch_sync_inflight`、`watch_lagged_resync_total`、`watch_sessions_killed_total` | 监控发布延迟、内存环覆盖窗口、慢订阅重同步与异常屏障恢复次数 |
| **选主与租约** | `leader_is_leader`、`leader_epoch`、`leader_changes_total`、`leader_renew_duration_seconds`、`leader_lease_remaining_seconds`、`lessor_reaped_leases_total` | 监控主备身份、任期切换、心跳续期延迟、剩余自围栏余量及租约回收速率 |

### 4.3 重点告警建议

- **选主安全余量告警**：活跃 Leader 的 `kubefoundation_leader_lease_remaining_seconds` 持续下降（例如低于 `self_fence_ms / 2`）或 `leader_changes_total` 频繁递增，通常意味着到 FDB 集群的网络抖动或 FDB 过载。
- **FDB 客户端瓶颈告警**：`kubefoundation_fdb_client_main_thread_busyness` 持续高于 `0.8` 时，可适当增大 `[fdb].client_threads`（默认 `4`）。
- **Watch 异常恢复告警**：`kubefoundation_watch_barrier_total` 持续增长（尤其是 `unknown_commit` 或 `buffer_offload`）或 `watch_buffer_lag_seconds` 飙升，说明 FDB 提交抖动或需要调大 `watch.publish_buffer_bytes`。
- **物理压缩积压告警**：`kubefoundation_compactor_lag_revisions` 持续扩大且不收敛时，检查 `compactor.max_batches_per_sec` 与 `compactor.concurrency` 是否偏保守。

---

## 5. 容量规划与缓存调优

基于大规模 K8s 压测与前后端缓存消融实验（详见[性能基准与缓存消融](benchmarks.md#4-缓存消融实验)），在内存预算分配上**优先满足前端 KubeFoundation 的 `value_cache` 并常驻 `commit_hints`**，再按写入热页为后端 FoundationDB Storage Server 配置 `storage_cache`。

### 5.1 活跃工作集估算

给定目标集群的节点数 $N_{\text{node}}$、Pod 总数 $N_{\text{pod}}$ 以及单对象落盘尺寸（单 Pod 基础 Protobuf 元数据约 `2.6 KiB` 加上注解与 Spec 扩展负载；单节点 Node 对象加 Lease 合计 $S_{\text{node}} \approx 8\text{ KiB}$），核心活跃工作集为：

$$W_{\text{active}} \approx N_{\text{pod}} \times S_{\text{pod}} + N_{\text{node}} \times S_{\text{node}}$$

### 5.2 前后端缓存配比规则

| 配置项 | 推荐配比 | 说明与底线约束 |
| --- | --- | --- |
| `[mvcc].value_cache_bytes` | **`1.3x–1.5x` $W_{\text{active}}$** | 预留滚动更新 `maxSurge` 新旧副本短暂并存及 Endpoints / ReplicaSet / Deployment 等对象空间，可将 LIST 与 CAS 旧值读的命中率推至 `99.9%+`，消掉 97%+ 跨网络回源读。内存紧张时最低配 `0.15x–0.4x` $W_{\text{active}}$ 仍可拦截高频旧值读（减少 41%–60% 回源读）。 |
| `[mvcc].commit_cache_entries` | 存活总键数的 **`1.5x–2x`** | 单条仅数十字节（百万 Pod 配 150 万–200 万条仅占百 MiB 级内存），在冷启动或值缓存未命中时将“查索引 + 读值”两跳合并为 1 RTT 并发预取，建议常驻。 |
| FDB 单进程 `storage_cache`（Redwood） | **`1x–1.5x` $\frac{R \times W_{\text{active}}}{P}$** | 设 FDB 副本数为 $R$、Storage Server 总进程数为 $P$；前端兜住读流量后，后端只需覆盖 5s 异步落盘热页与历史回收窗口，可将 L1 写提交命中率稳在 `93%–96%`。**TLog 与 Storage 同盘部署时保底 `>= 1 GiB`（不低于 `512 MiB`）**，避免后台随机读盘放大争抢 TLog fsync。 |
| `[fdb].client_threads` | 默认 `4` | 高 QPS 小对象场景下，若 `kubefoundation_fdb_client_main_thread_busyness` 持续高于 `0.8`，按需递增线程数以解除单事件循环 CPU 瓶颈。 |

### 5.3 典型规模参考配比

| 目标集群规模 | 估算 $W_{\text{active}}$ | `value_cache_bytes` | `commit_cache_entries` | FDB 单进程 `storage_cache`（$R=2, P=6$） |
| --- | --- | --- | --- | --- |
| 6,000 节点 · 12 万 Pod（20 KiB 负载） | ~2.6 GiB | `4 GiB` | `500,000` | `1–2 GiB`（6 进程合计 6–12 GiB） |
| 40,000 节点 · 80 万 Pod（20 KiB 负载） | ~17.6 GiB | `24–28 GiB` | `1,600,000` | `6–8 GiB`（6 进程合计 36–48 GiB） |
