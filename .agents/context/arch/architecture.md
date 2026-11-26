# 系统架构与模块依赖方向

> 来源核验状态：基于当前仓库源码与构建清单整理（核验日期：2026-11-26）；尚未经外部架构文档或静态依赖检查脚本交叉确认。

## 1. 系统定位与三层 Workspace 结构

KubeFoundation 是面向 **Kubernetes v1.35.5** 的 etcd v3.6.5 KV 协议子集实现，以 **FoundationDB（7.3.x）** 作为唯一持久化与线性一致性协调底座（见 [README.md](../../../README.md) 与 [Cargo.toml](../../../Cargo.toml)）。

### 已确立结构（Cargo Workspace）

| Crate                                                            | 职责                                                                                                                 | 对外与工作区依赖                                                                                                                                              |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [kubefoundation-proto](../../../kubefoundation-proto/Cargo.toml) | 编译并导出 vendored etcd v3.6.5 Protobuf / gRPC 定义（`authpb`、`etcdserverpb`、`mvccpb`）                           | `prost`、`tonic`、`tonic-prost`（构建期：`tonic-prost-build`、`protoc-bin-vendored`、`anyhow`）                                                               |
| [kubefoundation-core](../../../kubefoundation-core/Cargo.toml)   | FDB 事务执行、MVCC 存储布局、Revision 编解码、主备选主与 fencing、租约持久到期索引与批量回收、物理压缩、提交桥与 Watch 发布、应用编排、指标采集与 gRPC Service 实现 | `kubefoundation-proto`、`foundationdb`、`tokio`、`tonic`、`bincode`、`serde`、`toml`、`bytes`、`futures`、`thiserror`、`tracing`、`metrics`、`async-stream`、`getrandom` |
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
| `config`      | `Config`、`FdbConfig`、`ElectionConfig`、`MvccConfig`、`CompactorConfig`、`LeaseConfig`、`WatchConfig`、`ServerConfig` | 加载并校验 TOML 配置（`cluster_id`、`listen.*`、`fdb.*`、`election.*`、`mvcc.*`、`compactor.*`、`lease.*`、`watch.*`、`server.*`） |
| `error`       | `Error`                                                                                            | 领域错误定义、FDB 错误码常量（`NOT_COMMITTED`、`TRANSACTION_TIMED_OUT`）及 key 摘要脱敏                                                          |
| `util`        | `continue_key`、`fnv1a32`、`now_ms`、`wait_stop`、`sleep_or_stop`、`run_until_stop`                | 跨模块纯工具：半开区间键构造、FNV-1a 32 位哈希、毫秒时间戳、统一异步停止信号与任务运行器                                                         |
| `metrics`     | `TxOp`、`TxOutcome`、`TxCounters`、`RetryReason`、`ReclaimOutcome`、`ReapOutcome`、`register_metric_descriptions` | Prometheus 指标名常量、有限基数标签枚举、元数据描述与各子系统打点辅助                                                                            |
| `fdb`         | `Fdb`、`Tx`、`TxGuard`、`ReadTx`、`ReadOutcome`、`WriteTx`、`StepOutcome`、`CommitEvidence`、`TxBudget`、`WritePolicy`、`start` | 引导 FDB 网络线程、持有 `Arc<Database>`、统一事务预算（`SinglePoint` 固定 5s / `Deadline` / `DeadlineOnly` / `Unbounded`）、零 `BoxFuture` 原生 `on_error()` 读写驱动 `ReadTx` / `WriteTx` |
| `rev`         | `CommitVersion`、`RevisionCodec`                                                                   | FDB 10 字节 Versionstamp 与 etcd 64-bit `revision` 之间的无损映射                                                                                |
| `layout`      | `Layout`、`*Record`、`ValueHeader`                                                                 | 6 个子空间的 Tuple key 打包/解包与 `bincode` 定长整型编码（含 `key` 脱敏上下文，与 FDB 网络执行解耦）                                           |
| `cluster_meta`| `ClusterDb`、`ensure_cluster_meta`                                                                 | 集群 `Base`、`Schema` 与 `CompactRevision` 元数据幂等初始化校验，以及共享 `(Fdb, Layout, RevisionCodec)` 上下文封装                            |
| `command`     | `KeyValue`、`Event`、`PrevValueRef`、`CasTxn`、`RangeQuery`、`ChangePage`、`ChangePageLimit`、`WatchCreate`、`WatchFilter`、`KeySpan` | 服务层与执行/Watch 层之间的纯内部领域模型（无 proto 别名）及 Watch 匹配/事件字节估算常量与辅助                                              |
| `commit`      | `CommitStatus`、`CommitGuard`、`CommitBatch`、`PendingEvent`、`CommitAction`、`DirtyReason`       | 写路径与 Watch 发布者之间的共享提交桥：单锁原子管理 `inflight`、`buffered`、`ordered_head`、`barrier_floor`、`dirty_gen` 与 `local_committed_max` |
| `election`    | `Leadership`、`LeaderFence`、`campaign_until_leader`、`confirm_leader`、`renew_loop`、`step_down`  | 基于 FDB meta key 的单集群主备选主（`try_campaign` 与 `into_deadline_only` 复用的固定 5s `resolve_campaign`）、租约续期循环（`renew_loop`）、自围栏（`self_fence_ms`）、`LeaderEpoch` 围栏校验（`fence`）与主动卸任 |
| `mvcc`        | `Mvcc`、`MvccTxn`、`StorageStatus`、`RevokeStep`、`ExpiredLease`、`ExpiredLeases`                  | 纯存储层：`read_head` + 同步 `open_leader`、带事件写入口 `write_events`（提交后单次定型事件与 `PrevValueRef`）、无事件直驱 `WriteTx`、CAS、分页 Range + `PageCountCache`、计数器、Change 完整组扫描与 32 并发水合、Lease 到期索引查询与单步 `revoke_lease_step`、Compact/Reclaim 与只读状态探针 |
| `lessor`      | `Lessor`、`run_reaper`                                                                             | 租约调度层（无内存镜像表）：同步构造 `Lessor::new`，`grant` 写入后发 `Notify` 提示；`reaper` 查 FDB `LEASE_KEY_EXPIRY` 索引驱动 `revoke_lease_step` 并按最近未到期时间精确睡眠 |
| `compactor`   | `CompactorWake`、`wake_channel`、`run`                                                             | 物理回收调度任务：响应物理压缩唤醒或定时推进，按 `change_buckets()` 并发驱动 `Mvcc::reclaim_step`                                                |
| `watcher`     | `Watcher`、`PublishGate`、`Session`、`SessionControl`、`SessionReceiver`、`ValueCache`、`run_publisher` | 单 leader 内单一串行发布者 `publish_loop`（微批聚合、独占无锁 `ValueCache` 命中与 `resolve_watch_values` 补读、`ChangePage` 广播、统一屏障恢复 `recover_dirty` 与 `AdvanceProgress`）及并发 `snapshot_loop`；`SessionReceiver` 直接持有 `forward` `AbortHandle` 与单终态通道，`forward` 通过本地 `JoinSet` 管理 `sync_task` 与 `SyncingWatcher`/`SyncedWatcher` |
| `apply`       | `Applier`                                                                                          | 应用编排层：仅依赖 `mvcc`、`lessor`、`compactor`、`command`、`Error`；转发 `range` / `grant` / `compact`（含唤醒 `compactor`）；`txn` 直接调用 `mvcc.cas_txn` 并在 FDB 提交完成后立即返回，不等待 Watch 发布推进 |
| `service`     | `KvService`、`LeaseService`、`MaintenanceService`、`WatchService`、`HeaderCtx`                     | 实现 tonic gRPC Trait，校验并转换 etcd API 子集与内部 `command`、映射 `Error -> tonic::Status`、通过 `HeaderCtx` 统一构造 `ResponseHeader`         |
| `backend`     | `ClusterSession`、`Backend`、`BackendConfig`、`AdminProbe`、`TaskGroup`                            | 校验配置并装配 FDB 会话、选主、经 `Mvcc::read_head` 读取初始 `head` 与 `compact` 并创建共享 `Arc<CommitStatus>`、同步初始化 `Mvcc::open_leader`、`Lessor::new` 与 `Watcher::new`、构造 `Applier`、持有 `StorageStatus` 探针、托管四个后台循环并协调失主/优雅停机 |

## 3. 核心数据流（现有实践）

### 3.1 进程启动与主备接管流

1. [main.rs](../../../kubefoundation/src/main.rs) 解析 `--config <toml>`，`Config::load` 校验配置；`ClusterSession::open` 入口亦强制执行 `config.validate()?`。
2. `ClusterSession::open` 启动 FDB 客户端网络与数据库连接，调用 `cluster_meta::ensure_cluster_meta` 幂等初始化 `Base`、`Schema`（当前 `SCHEMA_VERSION = 14`）和 `CompactRevision`。
3. `ClusterSession::campaign` 进入 `campaign_until_leader`：通过 `observe_and_watch` 监听 `LeaderEpoch` / `LeaderHeartbeat` FDB watch，仅在无主、主动卸任（`LEADER_STATE_VACANT`）或心跳停滞超过 `lease_ms` 时通过 `try_campaign` 递增 `epoch` 抢主（遇 `maybe_committed` 经 `WriteTx::into_deadline_only` 进入固定 5s 墙钟上限的 `resolve_campaign`）。
4. `Backend::open_leader` 在 `self_fence_ms` 剩余预算内先经 `Mvcc::read_head`（`TxOp::WatchHead`）一次线性读取初始 `(head, compact)`，再创建共享 `Arc<CommitStatus>` 与 `StorageStatus`，同步初始化 `Mvcc::open_leader`、`Lessor::new` 与 `Watcher::new`（无需启动全量加载租约），随后执行 `election::confirm_leader` 首次续期确认，构建 `Applier` 并通过 `TaskGroup` 启动 `publisher`、`reaper`、`compactor`、`renewer` 四个后台任务。
5. `main.rs` 注册四个 tonic gRPC Service 并监听 `listen.client`；任一后台任务退出或失去 leadership（`Backend::wait`）时触发 `LOSS_DRAIN_TIMEOUT`（250ms）快速排水停服；收到 `SIGINT`/`SIGTERM` 时触发 `GRACEFUL_DRAIN_TIMEOUT`（5s）排水并执行 `election::step_down`。

### 3.2 线性一致写路径（`Applier` → `Mvcc`）

1. `KvService::txn` / `LeaseService::lease_grant` 经校验转换后进入 `Applier::txn` / `Applier::grant`。
2. `Applier::txn` 直接调用 `mvcc.cas_txn` 并在提交完成后立即返回（不等待 Watch 发布进度）；对带非零租约的 `Put`，`prepare_cas` 将 `LeaseRecord` 非快照读并入 `try_join!`，在 `compare` 匹配确认后校验记录存在且 `revoking == false`，借由 FDB 原生 OCC 与后台 `revoke_lease_step` 互斥防孤儿键。
3. 写事务按业务语义分流至 `WriteTx::step` 或 `Mvcc::write_events`：
   - **无 KV 事件写**（`put_lease`、`compact`、`reclaim_step`、`conflict_barrier_revision`）：直接驱动 `WriteTx::step` 并消费 `StepOutcome::{Retry, Done, Committed { value, evidence }, CommitUnknown}`。
   - **带 KV 事件写**（`cas_txn` 采用 `WritePolicy::AtMostOnce`、`revoke_lease_step` 采用 `WritePolicy::ReplaySafe`）：通过 `Mvcc::write_events` 仅在存在变更事件时登记 `CommitGuard`，提交拿到 `CommitEvidence::Stamp` 后单次遍历定型 `mod_revision` / `create_revision` 并构造 `PrevValueRef`（含 `buf_bytes`），通过 `CommitGuard::complete` 写入 `CommitStatus`（被淘汰批在锁外释放）。`ReplaySafe` 遇 `CommitEvidence::StampMissing` 时不重放写，交由 `CommitGuard::drop` 标记 `UnknownCommit` 触发屏障恢复。
4. 写操作通过 `MvccTxn::put` / `delete` / `attach` / `detach` 原子写入 `LatestRecord`、`ValueHeader` + payload 分块（`CHUNK_SIZE = 4096`）、带 `user_version = event_seq` 的分桶 `ChangeRecord`（`CHANGE_BUCKETS = 128`）、`/registry/` 计数器以及 `(3, vs, key)` 绑定索引。首次 `commit()` 前以 `max(max_revision(rv), local_committed_max) + 1`（再与 `barrier_floor` 取大）冻结 `InflightSlot` 下界。
5. FDB 明确返回 `is_retryable_not_committed()` 时，`CommitGuard::set_in_commit(false)` 在进入原生 `on_error()` 退避前立即移除旧尝试的 inflight 水位并唤醒发布者；下一次尝试重新登记。未知提交、版本戳失败与提交中的取消仍由活动 guard 标记 `UnknownCommit`。

### 3.3 读路径与 `/registry/` 计数快路径

1. `KvService::range` 经 `to_query` 转换为 `RangeQuery`，由 `Applier::range` 转发至 `Mvcc::range`。
2. `Mvcc::range` 先检测 `counter_target`：当 `revision == 0 && count_only` 且起止区间为 `/registry/<prefix>/` 到 `/registry/<prefix>0`（或 `/registry/` 到 `/registry0`）时，直接通过 `ReadTx` 快照读取 `SUB_COUNTER` 键，免扫描返回计数。
3. 否则进入 `RangeScan`：由 `ScanState` 固定跨事务逻辑快照 `ReadSnapshot { read_revision, header_revision }`，每次 FDB 读事务通过 `ReadTx` 原生 `on_error()` 重试返回 `AttemptDelta` 并在成功后由 `ScanState::absorb` 吸收；历史分页余量复用 `mvcc/page_cache.rs` 中的 `PageCountCache`；若键最新版本高于 `read_revision`，回退到 `SUB_VALUE` 用 `KeySelector::last_less_than` 定位历史版本并聚合分块（单块直接 `Bytes::from_owner` 零拷贝）。

### 3.4 Watch 路径

1. `watcher::run_publisher` 内通过 `tokio::select!` 并列运行单一串行 `publish_loop` 与周期采样的 `snapshot_loop`：`publish_loop` 独占无锁 `ValueCache`，从共享 `CommitStatus` 串行执行 `poll_action -> hydrate_commit_batches（优先命中片内最新态与 ValueCache，缺失键调用 Mvcc::resolve_watch_values / TxOp::WatchHydrate）-> PublishGate::publish(ChangePage) -> finish_drain / AdvanceProgress / recover_dirty`；异常恢复统一走 `conflict_barrier_revision()` + `[from_head + 1, target_v]` 前缀回放，并严格以实际推进水位 `swept_to` 调用 `finish_recovery(snapshot_gen, swept_to, target_v)`。`snapshot_loop` 按 `watch.metrics_interval_ms` 周期上报指标。
2. `Mvcc::change_page`（`TxOp::WatchRecover`）与 `Mvcc::sync_change_page`（`TxOp::WatchSync`）先以 `cached_compact_revision()` 快速拒绝已压缩请求，事务内分两步执行：`scan_complete_change_groups` 并发扫描分桶并切分为完整 `RevisionGroup`，`hydrate_revision_groups` 将多个完整组按 `WATCH_EVENT_CONCURRENCY = 32` 打包并发水合（超 32 事件单组按 32 分块水合），按完整 revision 组边界截断并封装为 `ChangePage`。
3. `WatchService::watch` 为每条双向流创建 `Watcher::session`：`SessionReceiver` 直接持有 `forward` 的 `AbortHandle`（Drop 时取消）和单次 `oneshot` 终态通道；`forward` 独占 `watchers`（`SyncingWatcher`/`SyncedWatcher`）、`pending_progress`、`local_head` 与 `JoinSet`（管理全部 `sync_task`），并以高优先级在所有等待点对 `wait_stop` 与 `next_sync_error` 共同 `select!`；落后时优先走 `PublishGate::replay_recent`，不命中或 `Lagged` 时降级为 `SyncingWatcher` 追赶，仅真实压实越界返回 `Canceled(compact_revision)`。

### 3.5 租约与压缩回收流

- **持久到期索引与单步回收**：`Mvcc::put_lease` 在同一事务内以两次 `SetVersionstampedKey` 原子写入 `LEASE_KEY_RECORD = 1` 与 `LEASE_KEY_EXPIRY = 2`（`(2, expire_at_ms, vs)`）。`lessor::run_reaper` 先注册 `wake.notified().enable()`，再调用 `Mvcc::find_expired_leases`：
  - 有到期或 `Revoking`（`expiry_ms = 0`）租约时，逐个循环调用 `Mvcc::revoke_lease_step`（Active → 设 `revoking = true` 并迁索引至 `0` → 分页按 `revoke_batch` / `revoke_page_bytes` 删除存活键与清理陈旧附件 → 末页同事务原子清 `Record` 与 `Expiry(0, vs)`；若 `Record` 缺失但索引残留则返回 `Error::DataLoss` fail-fast）。
  - 无到期项时，同一只读事务 `limit = 1` 读取最早未到期时间 `next_expiry_ms`，按 `min(next_expiry_ms - now_ms, scan_interval_ms)` 与 `wake` 信号精确等待。
- **压缩**：`Applier::compact` 调用 `mvcc.compact` 持久化提升 `CompactRevision` 元数据，并在 `physical = true` 时唤醒 `CompactorWake`；`compactor::run` 按唤醒或 `compactor.interval_ms`（默认 `300_000` ms）检查水位推进，按 `change_buckets()` 并发调用 `mvcc.reclaim_step` 清理历史版本、`LatestRecord` 孤儿墓碑及已回收 `ChangeRecord`（每批 `mvcc.compact_batch = 64`）。
