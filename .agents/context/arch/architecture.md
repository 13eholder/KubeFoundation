# 系统架构与模块依赖方向

> 来源核验状态：基于当前仓库源码与构建清单整理（核验日期：2026-11-18）；尚未经外部架构文档或静态依赖检查脚本交叉确认。

## 1. 系统定位与三层 Workspace 结构

KubeFoundation 是面向 **Kubernetes v1.35.5** 的 etcd v3.6.5 KV 协议子集实现，以 **FoundationDB（7.3.x）** 作为唯一持久化与线性一致性协调底座（见 [README.md](../../../README.md) 与 [Cargo.toml](../../../Cargo.toml)）。

### 已确立结构（Cargo Workspace）

| Crate                                                            | 职责                                                                                                                 | 对外与工作区依赖                                                                                                                                              |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [kubefoundation-proto](../../../kubefoundation-proto/Cargo.toml) | 编译并导出 vendored etcd v3.6.5 Protobuf / gRPC 定义（`authpb`、`etcdserverpb`、`mvccpb`）                           | `prost`、`tonic`、`tonic-prost`（构建期：`tonic-prost-build`、`protoc-bin-vendored`、`anyhow`）                                                               |
| [kubefoundation-core](../../../kubefoundation-core/Cargo.toml)   | FDB 事务执行、MVCC 存储布局、Revision 编解码、主备选主与 fencing、租约回收、物理压缩、Watch 缓存、指标采集与 gRPC Service 实现 | `kubefoundation-proto`、`foundationdb`、`tokio`、`tonic`、`bincode`、`serde`、`toml`、`bytes`、`futures`、`thiserror`、`tracing`、`metrics`、`async-stream`、`getrandom` |
| [kubefoundation](../../../kubefoundation/Cargo.toml)             | CLI 与守护进程入口，解析 TOML 配置、初始化 JSON 日志与 Prometheus 指标、托管 Admin HTTP（`/metrics`、`/healthz`、`/readyz`）、驱动 `ClusterSession` 选主并托管 tonic gRPC Server 与优雅停机 | `kubefoundation-proto`、`kubefoundation-core`、`tokio`、`tonic`、`tracing`、`tracing-subscriber`、`metrics`、`metrics-exporter-prometheus`、`http`、`hyper`、`hyper-util`、`http-body-util`、`bytes` |

依赖方向严格为单向有向无环图（[Cargo.toml](../../../Cargo.toml)）：

```text
kubefoundation (bin)
   ├──▶ kubefoundation-core (lib) ──▶ kubefoundation-proto (lib)
   └──▶ kubefoundation-proto (lib)
```

> 边界说明：各层允许与禁止的访问规则见 [interfaces.md](../convention/interfaces.md)。

## 2. `kubefoundation-core` 组件职责

所有组件定义在 [kubefoundation-core/src/lib.rs](../../../kubefoundation-core/src/lib.rs) 中，根模块启用 `#![deny(unreachable_pub)]`：

| 模块          | 核心类型 / 入口                                                                                    | 职责                                                                                                                                             |
| ------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `config`      | `Config`、`FdbConfig`、`ElectionConfig`、`StoreConfig`、`WatchConfig`、`ServerConfig`              | 加载并校验 TOML 配置（`cluster_id`、`listen.client`、`listen.admin`、`fdb.*`、`election.*`、`store.*`、`watch.*`、`server.*`）                   |
| `error`       | `Error`                                                                                            | 领域错误定义、FDB 错误码常量（`NOT_COMMITTED`、`TRANSACTION_TIMED_OUT`）及 key 摘要脱敏                                                          |
| `util`        | `continue_key`、`fnv1a32`、`wait_flag`、`sleep_or_stop`                                            | 跨模块纯工具：半开区间键构造、FNV-1a 32 位哈希、异步停止信号等待                                                                                 |
| `metrics`     | `TxOp`、`TxOutcome`、`register_metric_descriptions`                                                | Prometheus 指标名常量、有限基数标签枚举、元数据描述与各子系统打点辅助                                                                            |
| `fdb`         | `Fdb`、`Tx`、`WriteTx`、`CommitWitness`、`start`                                                   | 引导 FDB 网络线程、持有 `Arc<Database>`、`Tx` 事务观测封装、可重试读执行器 `Fdb::read`、写事务驱动 `WriteTx` 及统一未知提交恢复 `resolve_commit` |
| `rev`         | `CommitVersion`、`RevisionCodec`                                                                   | FDB 10 字节 Versionstamp 与 etcd 64-bit `revision` 之间的无损映射                                                                                |
| `layout`      | `Layout`、`*Record`、`ValueHeader`                                                                 | 7 个子空间的 Tuple key 打包/解包与 `bincode` 定长整型编码（与 FDB 网络执行解耦）                                                                 |
| `cluster_meta`| `ClusterDb`、`ensure_cluster_meta`                                                                 | 集群 `Base`、`Schema` 与 `CompactRevision` 元数据幂等初始化校验，以及共享 `(Fdb, Layout, RevisionCodec)` 上下文封装                            |
| `fence`       | `LeaderFence`                                                                                      | 单一事实源持有当前任期 `(epoch, owner, lost)`，提供事务内 `LeaderEpoch` 围栏校验与失主信号广播                                                   |
| `command`     | `KeyValue`、`Event`、`CasTxn`、`RangeQuery`、`WatchCreate`、`WatchFilter`、`KeyFilter`             | 服务层与存储/Watch 层之间的纯内部领域模型（无 proto 别名）及 Watch 匹配/事件字节估算辅助                                                         |
| `election`    | `Leadership`、`campaign_until_leader`、`confirm_leader`、`renew_loop`、`step_down`                 | 基于 FDB meta key 的单集群主备选主、租约续期循环（`renew_loop`）、自围栏（`self_fence_ms`）与主动卸任                                          |
| `store`       | `Store`、`StorageStatus`、`run_lessor`、`run_compactor`                                            | FDB 存储核心：单键 CAS 写入、并发分页 Range、`/registry/` 计数、`value` 分块读取、Lease 授予与回收、逻辑与物理压缩、Receipt GC 与只读状态探针    |
| `watcher`     | `Watcher`、`Session`、`run_tailer`                                                                 | 单 leader 内共享的事件尾随缓存（默认 1 GiB）与尾随循环（`run_tailer`）；管理 `Session` 从 `Syncing` 到 `Synced` 切换                            |
| `service`     | `KvService`、`LeaseService`、`MaintenanceService`、`WatchService`、`HeaderCtx`                     | 实现 tonic gRPC Trait，校验并转换 etcd API 子集与内部 `command`、映射 `Error -> tonic::Status`、通过 `HeaderCtx` 统一构造 `ResponseHeader`         |
| `backend`     | `ClusterSession`、`Backend`、`AdminProbe`、`TaskGroup`                                             | 装配 FDB 会话、选主、暴露探针与采样句柄、通过 `TaskGroup` 托管四个后台循环、监控失主并协调优雅停机                                               |

## 3. 核心数据流（现有实践）

### 3.1 进程启动与主备接管流

1. [main.rs](../../../kubefoundation/src/main.rs) 解析 `--config <toml>`，`Config::load` 校验配置。
2. `ClusterSession::open` 启动 FDB 客户端网络与数据库连接，调用 `cluster_meta::ensure_cluster_meta` 幂等初始化 `Base`、`Schema`（当前 `SCHEMA_VERSION = 9`）和 `CompactRevision`。
3. `ClusterSession::campaign` 进入 `campaign_until_leader`：通过 `observe_and_watch` 监听 `LeaderEpoch` / `LeaderHeartbeat` FDB watch，仅在无主、主动卸任（`LEADER_STATE_VACANT`）或心跳停滞超过 `lease_ms` 时通过 `try_campaign` 递增 `epoch` 抢主（含 `maybe_committed` 恢复）。
4. `Backend::open_leader` 在 `self_fence_ms` 剩余预算内构建 `Store` 与 `HeaderCtx`、初始化 `Watcher` 并完成 `election::confirm_leader` 首次续期确认，随后通过 `TaskGroup` 启动 `watcher::run_tailer`、`store::run_lessor`、`store::run_compactor`、`election::renew_loop` 四个后台任务。
5. `main.rs` 注册四个 tonic gRPC Service 并监听 `listen.client`；任一后台任务退出或失去 leadership（`Backend::wait`）时触发 `LOSS_DRAIN_TIMEOUT`（250ms）快速排水停服；收到 `SIGINT`/`SIGTERM` 时触发 `GRACEFUL_DRAIN_TIMEOUT`（5s）排水并执行 `election::step_down`。

### 3.2 线性一致写路径（CAS Txn & Lease Grant）

1. `KvService::txn` / `LeaseService::lease_grant` 经 `to_cas` 与参数校验进入 `Store::cas_txn` / `Store::grant_lease`。
2. `Store` 从单一 `SeqTracker` 获取单调请求序号 `seq`，通过 `WriteTx::step_idempotent` 驱动 `prepare_*`：
   - 并发读取 `get_read_version`、`fence_leader`（经 `LeaderFence::check` 校验 FDB 中 `LeaderEpoch` 仍为当前 `epoch` + `owner` + `ACTIVE`）及目标状态。
   - 调用 `prepare_receipt` 为 `(epoch, seq)` 写入带 read conflict range 的版本戳凭证（`SetVersionstampedValue`）。
   - 通过 `SetVersionstampedKey` / `SetVersionstampedValue` 原子写入 `LatestRecord`（内嵌 `ValueHeader`）、`ValueHeader`（chunk 0）+ 分块 payload（`CHUNK_SIZE = 1024`）、分桶 `ChangeRecord`（`CHANGE_BUCKETS = 128`）以及 `Add` 原子递增 `/registry/` 前缀计数器。
3. 提交成功通过 `tx.get_versionstamp()` 换算 `revision` 并唤醒 `Store::notify_changes`；若遇到 `maybe_committed` 或 `get_versionstamp()` 失败，经 `Fdb::resolve_commit` 与 `ReceiptWitness` 对凭证 key 执行对称读/写冲突屏障收敛（原理见 [foundationdb.md](../domain/foundationdb.md) §4.3）。

### 3.3 读路径与 `/registry/` 计数快路径

1. `KvService::range` 经 `to_query` 转换为 `RangeQuery`。
2. `Store::range` 先检测 `fast_path_counter`：当 `revision == 0 && count_only` 且起止区间为 `/registry/<prefix>/` 到 `/registry/<prefix>0` 时，直接快照读取 `SUB_COUNTER` 键，免扫描返回计数。
3. 否则进入 `range_scan`：跨批复用同一 `(read_revision, header_revision)`，通过 `Fdb::read` 分批扫描 `SUB_LATEST`（`SCAN_BATCH = 256`，并发度 `SCAN_CONCURRENCY = 8`）；若键最新版本高于 `read_revision`，回退到 `SUB_VALUE` 用 `KeySelector::last_less_than` 定位历史版本并聚合分块（单块直接 `Bytes::from_owner` 零拷贝）。

### 3.4 Watch 路径

1. `watcher::run_tailer` 在 `Store::wait_changes` 唤醒或 100ms 轮询下读取 `watch_head` 并分页拉取 `SUB_CHANGE` 128 个桶（`watch_page` 归并排序各桶变化事件并限制单页 `PAGE_BYTES = 1 MiB`），写入固定 1 GiB 容量 `WatchCache`。
2. `WatchService::watch` 为每条双向流创建 `Watcher::session`：`start_revision > cache.head` 直接注册为 `Synced` 由 `forward` 任务从 `WatchCache` 过滤投递；落后于 `cache.head` 的先由 `sync_task` 直读 FDB 追平再原子切换为 `Synced`。

### 3.5 租约与压缩回收流

- **租约过期与收据清理**：`store::run_lessor` 每 `500ms` 调用 `ReceiptGc::step` 清理已完成序号段的 req receipts，并按 `LEASE_KEY_EXPIRE` 扫描已过期租约，两阶段（先置 `expiring = true` 阻断新绑定，再分批删除绑定键并触发 `notify_changes`，单次租约回收上限默认 `reap_batch = 1000`）清理。
- **压缩**：`KvService::compact` 提交更新 `CompactRevision` 元数据（逻辑压缩）；`store::run_compactor` 在 `physical = true` 时立即唤醒，或每 `compact_interval_ms`（默认 `300_000` ms / 5 分钟）定时唤醒检查逻辑水位推进并按 `CHANGE_BUCKETS` 逐桶清理旧历史版本、清除已删除键的孤儿 `LatestRecord` 墓碑及已回收的 `ChangeRecord`（每批 `COMPACT_BATCH = 64`）。


