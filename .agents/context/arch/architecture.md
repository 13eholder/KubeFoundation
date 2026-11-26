# 系统架构与模块依赖方向

> 来源核验状态：基于当前仓库源码与构建清单整理（核验日期：2026-11-26）；尚未经外部架构文档或静态依赖检查脚本交叉确认。

## 1. 系统定位与三层 Workspace 结构

KubeFoundation 是面向 **Kubernetes v1.35.5** 的 etcd v3.6.5 KV 协议子集实现，以 **FoundationDB（7.3.x）** 作为唯一持久化与线性一致性协调底座（见 [README.md](../../../README.md) 与 [Cargo.toml](../../../Cargo.toml)）。

### 已确立结构（Cargo Workspace）

| Crate                                                            | 职责                                                                                                                 | 对外与工作区依赖                                                                                                                                              |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [kubefoundation-proto](../../../kubefoundation-proto/Cargo.toml) | 编译并导出 vendored etcd v3.6.5 Protobuf / gRPC 定义（`authpb`、`etcdserverpb`、`mvccpb`）                           | `prost`、`tonic`、`tonic-prost`（构建期：`tonic-prost-build`、`protoc-bin-vendored`、`anyhow`）                                                               |
| [kubefoundation-core](../../../kubefoundation-core/Cargo.toml)   | FDB 事务执行、MVCC 存储布局、Revision 编解码、主备选主与 fencing、租约持久到期索引与批量回收、物理压缩、提交桥与 Watch 发布、指标采集与 gRPC Service 实现 | `kubefoundation-proto`、`foundationdb`、`tokio`、`tonic`、`bincode`、`serde`、`toml`、`bytes`、`futures`、`thiserror`、`tracing`、`metrics`、`async-stream`、`getrandom` |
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
| `error`       | `Error`、`Error::is_transient`                                                                     | 领域错误定义、瞬态错误统一判定、FDB 错误码常量（`NOT_COMMITTED`、`TRANSACTION_TIMED_OUT`）及 key 摘要脱敏                                      |
| `util`        | `continue_key`、`fnv1a32`、`now_ms`、`BG_RETRY_BACKOFF`、`wait_stop`、`sleep_or_stop`、`run_until_stop` | 跨模块纯工具：半开区间键构造、FNV-1a 32 位哈希、毫秒时间戳、统一后台退避与异步停止信号/任务运行器                                              |
| `metrics`     | `TxOp`、`TxOutcome`、`TxCounters`、`RetryReason`、`ReclaimOutcome`、`ReapOutcome`、`register_metric_descriptions` | Prometheus 指标名常量、有限基数标签枚举（含只读 `TxOp::CompactRevision`）、元数据描述与各子系统打点辅助                                          |
| `fdb`         | `Fdb`、`Tx`、`TxBudget`、`WritePolicy`、`WriteStep`、`WriteResult`、`StampedResult`、`CommitHook`、`NoopHook`、`timeout_opt`、`start` | 引导 FDB 网络线程、持有 `Arc<Database>`、二变体预算（`SinglePoint` 5s / `Deadline` + `batch_op()` 10s，创建时一次性 FDB timeout）、统一读写驱动 `Fdb::read` / `Fdb::write` / `Fdb::write_stamped`（显式只读 `ctx: &C` 与零动态分发 `CommitHook`） |
| `rev`         | `CommitVersion`、`RevisionCodec`                                                                   | FDB 10 字节 Versionstamp 与 etcd 64-bit `revision` 之间的无损映射                                                                                |
| `layout`      | `Layout`、`*Record`、`ValueHeader`                                                                 | 6 个子空间的 Tuple key 打包/解包与定长 helper 封装的 `bincode` 编解码（保留全部语义与 `user_version` 校验，与 FDB 网络执行解耦）               |
| `cluster_meta`| `ClusterDb`、`ensure_cluster_meta`                                                                 | 集群 `Base`、`Schema` 与 `CompactRevision` 元数据幂等初始化校验，以及共享 `(Fdb, Layout, RevisionCodec)` 上下文封装                            |
| `command`     | `KeyValue`、`Event`、`PrevValueRef`、`CasTxn`、`RangeQuery`、`ChangePage`、`ChangePageLimit`、`WatchCreate`、`WatchFilter`、`KeySpan` | 服务层与执行/Watch 层之间的纯内部领域模型（无 proto 别名）及 Watch 匹配/事件字节估算常量与辅助                                              |
| `commit`      | `CommitTracker`、`CommitGuard`、`CommitBatch`、`PendingEvent`、`CommitAction`、`DirtyReason`       | 写路径与 Watch 发布者之间的共享提交桥：单锁原子管理 `inflight`、`buffered`（双字节口径 `buf_bytes`/`hydrate_bytes` 与 `in_publish` 统一整清 `BufferOffload`）、二态 `CommitGuard`、`ordered_head`、`barrier_floor`、`dirty_gen`、`WaitUntil` 与 `requeue_drain`/`advance_recovered_head`/`finish_progress` |
| `election`    | `Leadership`、`LeaderFence`、`campaign_until_leader`、`confirm_leader`、`renew_loop`、`step_down`  | 基于 FDB meta key 的单集群主备选主（幂等 `ReplaySafe` `try_campaign` 与 `observe_and_watch` 孤儿任期立即回收）、租约续期循环（`renew_loop`）、自围栏（`self_fence_ms`）、`LeaderEpoch` 围栏校验（`LeaderFence::check`）与主动卸任 |
| `mvcc`        | `Mvcc`、`MvccTxn`、`StorageStatus`、`RevokeStep`、`ExpiredLease`、`ExpiredLeases`                  | 纯存储层：`read_head` + 同步 `open_leader`、带事件写入口 `write_events`（`AtMostOnce` + `EventCommitHook`）、CAS、单键 `range_point` 快路径、分页 `RangeScan` + `PageCountCache`、计数器、Change 全链路首组豁免 2s 软窗口与连续多窗口 32 并发水合、不透明 `ExpiredLease` 驱动的单步 `revoke_lease_step`、Compact/Reclaim 与只读状态探针 |
| `lessor`      | `Lessor`、`run_reaper`                                                                             | 租约调度层（无内存镜像表、不依赖 `layout`）：同步构造 `Lessor::new`，`grant` 写入后发 `Notify` 提示；`reaper` 查 FDB 到期索引驱动 `revoke_lease_step(&mut lease)` 并按最近未到期时间精确睡眠 |
| `compactor`   | `Compactor`、`run`                                                                                 | 物理回收调度层（与 `Lessor` 对称）：`Compactor::new`、`Compactor::compact(revision, physical)`、`compactor::run` 先注册 `notified().enable()` 再检查逻辑水位并按 `change_buckets()` 并发驱动 `Mvcc::reclaim_step` |
| `watcher`     | `Watcher`、`PublishGate`、`WatchStream`、`WatchStreamControl`、`WatchStreamReceiver`、`ValueCache`、`run_publisher` | 单 leader 内单一串行发布者 `publish_loop`（微批聚合、独占无锁 `ValueCache` 命中与 `resolve_watch_values` 补读、瞬态失败重置 `prev_kv` 后 `requeue_drain`、`ChangePage` 广播、固定 `(snapshot_gen, target_v, cursor, swept_to)` 页重试的统一屏障恢复 `recover_dirty` 与 `finish_progress`）及并发 `snapshot_loop`；`PublishGate` 采用 `AtomicI64` `head`；`WatchStreamReceiver::recv` 具备取消安全性；`forward.rs` 收敛为 `WatchStreamRunner` 与统一 `catch_up_or_sync` |
| `service`     | `KvService`、`LeaseService`、`MaintenanceService`、`WatchService`、`HeaderCtx`                     | 实现 tonic gRPC Trait，直接绑定 `KvService(Mvcc, Compactor)`、`LeaseService(Lessor)`、`WatchService(Watcher)`（单层 `try_stream!` 输出队列）、`MaintenanceService(StorageStatus)`；单一 `into_status` 映射错误与 `HeaderCtx` 构造 `ResponseHeader` |
| `backend`     | `ClusterSession`、`Backend`、`BackendConfig`、`AdminProbe`、`TaskGroup`                            | 校验配置并装配 FDB 会话、选主、经 `Mvcc::read_head` 读取初始 `head` 与 `compact` 并创建共享 `Arc<CommitTracker>`、同步初始化 `Mvcc::open_leader`、`Lessor::new`、`Compactor::new` 与 `Watcher::new`、持有 `StorageStatus` 探针、托管四个后台循环并协调失主/优雅停机 |

## 3. 核心数据流（现有实践）

### 3.1 进程启动与主备接管流

1. [main.rs](../../../kubefoundation/src/main.rs) 解析 `--config <toml>`，`Config::load` 校验配置（含 `fdb.cluster_file` 与 `publish_buffer_bytes >= page_bytes`）；`ClusterSession::open` 入口亦强制执行 `config.validate()?`。
2. `ClusterSession::open` 启动 FDB 客户端网络与数据库连接，调用 `cluster_meta::ensure_cluster_meta` 幂等初始化 `Base`、`Schema`（当前 `SCHEMA_VERSION = 14`）和 `CompactRevision`。
3. `ClusterSession::campaign` 进入 `campaign_until_leader`：通过 `observe_and_watch` 监听 `LeaderEpoch` / `LeaderHeartbeat` FDB watch，发现无主、主动卸任（`LEADER_STATE_VACANT`）、心跳停滞超过 `lease_ms` 或本进程遗留孤儿任期（`owner == self_owner && ACTIVE`）时，立即通过幂等 `ReplaySafe` 的 `try_campaign` 竞选并递增 `epoch`（孤儿任期无需等待 `lease_ms`）。
4. `Backend::open_leader` 在 `self_fence_ms` 剩余预算内先经 `Mvcc::read_head`（`TxOp::WatchHead`）一次线性读取初始 `(head, compact)`，再创建共享 `Arc<CommitTracker>` 与 `StorageStatus`，同步初始化 `Mvcc::open_leader`、`Lessor::new`、`Compactor::new` 与 `Watcher::new`，随后执行 `election::confirm_leader` 首次续期确认，并通过 `TaskGroup` 启动 `publisher`、`reaper`、`compactor`、`renewer` 四个后台任务。
5. `main.rs` 注册四个 tonic gRPC Service 并监听 `listen.client`；任一后台任务退出或失去 leadership（`Backend::wait`）时触发 `loss_drain_timeout_ms`（250ms）快速排水停服；收到 `SIGINT`/`SIGTERM` 时触发 `graceful_drain_timeout_ms`（5s）排水并执行 `election::step_down`。

### 3.2 线性一致写路径（`Service` → `Mvcc` / `Lessor` / `Compactor`）

1. `KvService::txn` 直接调用 `mvcc.cas_txn` 并在 FDB 提交完成后立即返回（不等待 Watch 发布进度）；`LeaseService::lease_grant` 直接调用 `lessor.grant`；`KvService::compact` 直接调用 `compactor.compact`。
2. 对带非零租约的 `Put`，`prepare_cas` 将 `LeaseRecord` 非快照读并入 `try_join!`，在 `compare` 匹配确认后校验记录存在且 `revoking == false`，借由 FDB 原生 OCC 与后台 `revoke_lease_step` 互斥防孤儿键。
3. 写事务按业务语义经 `Fdb::write` / `Fdb::write_stamped` 或 `Mvcc::write_events` 执行：
   - **无 KV 事件写**（`put_lease`、`compact`、`reclaim_step`、`conflict_barrier_revision`）：分别使用 `Fdb::write_stamped`（`NoopHook`）或 `Fdb::write`（明确指定 `WritePolicy` 与 `TxBudget`）。
   - **带 KV 事件写**（`cas_txn` 使用 `TxBudget::SinglePoint`、`revoke_lease_step` 使用 `TxBudget::batch_op()`，均采用 `WritePolicy::AtMostOnce`）：通过 `Mvcc::write_events` 与 `EventCommitHook`，在 `get_approximate_size().await` 之后、紧贴 `tx.commit()` 前通过 `on_before_commit` 登记二态 `CommitGuard`；明确未提交时经 `on_not_committed` 在 `on_error()` 退避前立即 `release()`；提交成功取回 versionstamp 后单次定型事件与双字节估算（`buf_bytes`/`prev_bytes`）并 `complete` 至 `CommitTracker`。未知提交、版本戳失败或取消由活动 `CommitGuard::drop` 标 `UnknownCommit` 触发屏障恢复。
4. 写操作通过 `MvccTxn::put` / `delete` / `attach` / `detach` 原子写入 `LatestRecord`、`ValueHeader` + payload 分块（`CHUNK_SIZE = 4096`）、带 `user_version = event_seq` 的分桶 `ChangeRecord`（`CHANGE_BUCKETS = 128`）、`/registry/` 计数器以及 `(3, vs, key)` 绑定索引。

### 3.3 读路径与快路径

1. `KvService::range` 经 `to_query` 转换为 `RangeQuery` 直接调用 `Mvcc::range`。
2. `Mvcc::range` 分为三条路径：
   - **计数器快路径（`range_fast_count`）**：`revision == 0 && count_only` 且命中 `/registry/<prefix>/` 或 `/registry/` 时，经 `Fdb::read` 快照读 `SUB_COUNTER`。
   - **单键点查快路径（`range_point`）**：`KeySpan::Point(key)` 单次 `Fdb::read(TxOp::Range, TxBudget::SinglePoint)` 并发执行 `get_read_version`、`tx.get(latest_key)` 与按需 `refresh_compact_revision`，即使键不存在也严格校验 `FutureRevision`/`Compacted` 并保持 `header_revision = current`。
   - **范围扫描（`RangeScan`）**：单次 FDB 读事务受 `TxBudget::SinglePoint` (5s) 硬护栏与内层 2s / 16 批主动续扫保护，`read_batch` 首轮保持 `get_range + refresh_compact_revision` 并发（零额外 RTT）；历史分页余量复用 `PageCountCache`；历史版本经 `SUB_VALUE` `KeySelector::last_less_than` 定位并聚合分块（单块零拷贝 `Bytes::from_owner`）。

### 3.4 Watch 路径

1. `watcher::run_publisher` 内通过 `tokio::select!` 并列运行单一串行 `publish_loop` 与周期采样的 `snapshot_loop`：`publish_loop` 独占无锁 `ValueCache`，从共享 `CommitTracker` 串行执行 `poll_action -> hydrate_commit_batches（优先命中片内最新态与 ValueCache，缺失键调用 Mvcc::resolve_watch_values / TxOp::WatchHydrate；瞬态失败时先重置 prev_kv 再 requeue_drain 并退避重试）-> PublishGate::publish(ChangePage) -> finish_drain / finish_progress / recover_dirty`；异常恢复在 `recover_dirty` 内建立固定 `(snapshot_gen, target_v, cursor, swept_to)`，分页重试不重复发起 `conflict_barrier_revision()`，每页完成后推进 `advance_recovered_head(swept_to)` 并最终调用 `finish_recovery`。
2. `Mvcc::change_page`（`TxOp::WatchRecover`）与 `Mvcc::sync_change_page`（`TxOp::WatchSync`）均采用 `TxBudget::batch_op()` (10s) 硬护栏与全链路首组豁免的 2s 软窗口（初始化读取、Round 0 全桶扫描含单桶 tail completion 及首组水合均不受 2s 软截止中断）；`hydrate_revision_groups` 在单个循环中连续推进多个 ≤32 事件并发窗口直至耗尽、达 `page_bytes` 或后续组越过软截止，永不切分 revision 组。
3. `WatchService::watch` 采用单层 `try_stream!` 直接桥接 `watcher.stream(watcher.event_queue()).split()`（保留 `reading = false` 半关闭排空与取消安全的 `WatchStreamReceiver::recv` 终态错误传播）；`WatchStreamRunner` 统一 `create_watch`（先验 `compact`）与 `handle_lagged`（原子重订阅 `handoff_head`、跨 `await` 保留 watcher 原位防计数泄漏、复用 `catch_up_or_sync` 优先命中 `recent` 并由 `catch_up_or_sync` 唯一处理压缩取消），`sync_task` 使用 `project_owned` 移动投影。

### 3.5 租约与压缩回收流

- **持久到期索引与单步回收**：`Mvcc::put_lease` 在同一事务内以两次 `SetVersionstampedKey` 原子写入租约记录与到期索引。`lessor::run_reaper` 先注册 `wake.notified().enable()`，再调用 `Mvcc::find_expired_leases`：
  - 有到期或 `Revoking` 租约时，逐个循环调用 `Mvcc::revoke_lease_step(&mut lease, ...)`（`Mvcc` 仅在提交成功且返回 `RevokeStep::Continue` 后内部将 `lease` 迁移至 revoking 态；若 `Record` 缺失但索引残留则返回 `Error::DataLoss` fail-fast）。
  - 无到期项时，同一只读事务 `limit = 1` 读取最早未到期时间 `next_expiry_ms`，按 `min(next_expiry_ms - now_ms, scan_interval_ms)` 与 `wake` 信号精确等待。
- **压缩**：`Compactor::compact` 调用 `mvcc.compact` 持久化提升 `CompactRevision` 元数据，并在 `physical = true` 时唤醒 `Compactor.wake`；`compactor::run` 先注册 `notified().enable()` 再通过 `mvcc.compact_revision()`（`TxOp::CompactRevision`）检查水位推进，按 `change_buckets()` 并发调用 `mvcc.reclaim_step` 清理历史版本、`LatestRecord` 孤儿墓碑及已回收 `ChangeRecord`（每批 `mvcc.compact_batch = 64`），全部桶完成后更新 `last_reclaimed`。
