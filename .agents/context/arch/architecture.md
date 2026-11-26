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
| `fdb`         | `Fdb`、`Tx`、`TxBudget`、`WritePolicy`、`WriteStep`、`StampedWrite`、`CommitHook`、`timeout_opt`、`start` | 引导 FDB 网络线程、持有 `Arc<Database>`、二变体预算（`Op` 5s / `Deadline` + `batch_op()` 10s，创建时一次性 FDB timeout）、统一读写驱动 `Fdb::read` / `Fdb::write` / `Fdb::write_stamped` / `Fdb::write_stamped_with_hook`（显式只读结构引用 `ctx: &C`、提交成功后不反悔超时、零动态分发 `CommitHook`） |
| `rev`         | `CommitVersion`、`RevisionCodec`                                                                   | FDB 10 字节 Versionstamp 与 etcd 64-bit `revision` 之间的无损映射（47-bit 版本差含 `+1` 余量 fail-fast 保护）                                   |
| `layout`      | `Layout`、`*Record`、`ValueHeader`                                                                 | 6 个子空间的 Tuple key 打包/解包与定长 helper 封装的 `bincode` 编解码（保留全部语义与 `user_version` 校验，与 FDB 网络执行解耦）               |
| `cluster_meta`| `ClusterDb`、`ensure_cluster_meta`                                                                 | 集群 `Base`、`Schema` 与 `CompactRevision` 元数据幂等初始化校验，以及共享 `(Fdb, Layout, RevisionCodec)` 上下文封装                            |
| `command`     | `KeyValue`、`Event`、`PrevValueRef`、`CasTxn`、`RangeQuery`、`ChangePage`、`ChangePageLimit`、`WatchCreate`、`WatchFilter`、`KeySpan` | 服务层与执行/Watch 层之间的纯内部领域模型（无 proto 别名）及 Watch 匹配/事件字节估算常量与辅助                                              |
| `commit`      | `CommitTracker`、`CommitGuard`、`CommitBatch`、`PendingEvent`、`CommitAction`、`DirtyReason`       | 写路径与 Watch 发布者之间的共享提交桥：单锁原子管理 `inflight`、`buffered`（单一预留计费 `bytes` 与 `in_publish`、`complete_batch` 唯一判脏 `BufferOffload`）、二态 `CommitGuard`、`ordered_head`、`barrier_floor`、单消费者 `pending_dirty`（含 `HydrateFailed`）、`WaitUntil` 与 `abort_drain`/`advance_head` |
| `election`    | `Leadership`、`LeaderFence`、`campaign_until_leader`、`confirm_leader`、`run_renewer`、`step_down`  | 基于 FDB meta key 的单集群主备选主（共享 `read_election_state`、幂等 `ReplaySafe` `try_campaign` 与 `observe_and_watch` 孤儿任期立即回收）、合并后的 `renew.rs` 续期确认与后台循环（`run_renewer`）、自围栏（`self_fence_ms`）、`LeaderEpoch` 围栏校验（`LeaderFence::check` 与 fail-closed `wait_lost`）与主动卸任 |
| `mvcc`        | `Mvcc`、`MvccTxn`、`StorageStatus`、`RevokeStep`、`ExpiredLease`、`ExpiredLeases`                  | 纯存储层：`read_head` + 同步 `open_leader`、带任期围栏的 `current_revision`/`watch_create_snapshot`、单事务纯写冲突 `conflict_barrier_revision`、带事件写入口 `write_events`（`AtMostOnce` + `EventCommitHook`）、CAS、单键 `range_point` 快路径、分页 `RangeScan` + `PageCountCache`、原始字节有界深度计数器、Change 全链路首组豁免 2s 软窗口与连续多窗口 32 并发水合、首步与首批删键合并的 `revoke_lease_step`、Compact/Reclaim 与只读状态探针 |
| `lessor`      | `Lessor`、`run_reaper`                                                                             | 租约调度层（无内存镜像表、不依赖 `layout`）：同步构造 `Lessor::new`，`grant` 写入后发 `Notify` 提示；`reaper` 查 FDB 到期索引驱动 `revoke_lease_step(&mut lease)` 并按最近未到期时间精确睡眠 |
| `compactor`   | `Compactor`、`run_compactor`                                                                       | 物理回收调度层（与 `Lessor` 对称）：`Compactor::new`、`Compactor::compact(revision, physical)`、`compactor::run_compactor` 先注册 `notified().enable()` 再检查逻辑水位并按 `change_buckets()` 并发驱动 `Mvcc::reclaim_step` |
| `watcher`     | `Watcher`、`PublishGate`、`WatchStream`、`WatchStreamControl`、`WatchStreamReceiver`、`ProgressTracker`、`ValueCache`、`run_publisher` | 单 leader 内 `tokio::select!` 并列运行单一串行 `publish_loop`（微批聚合、独占无锁 `ValueCache` 命中与 `resolve_watch_values` 补读、瞬态失败 `abort_drain(HydrateFailed)` 走唯一屏障恢复、`ChangePage` 广播、固定 `(target_v, cursor, swept_to)` 页重试与前置无前进 fail-fast 的 `recover_dirty`）、常驻 `periodic_progress_loop`（循环体内判定 `has_progress_notify_watchers()` 驱动全局周期水位推进）与 `snapshot_loop`；`PublishGate` 内联 `cached_compact` 预检；`forward.rs` 统一 `WatcherEntry`（无 `handoff_rev` / `sweep_target`）与 `progress.rs` 独立 `ProgressTracker` |
| `service`     | `KvService`、`LeaseService`、`MaintenanceService`、`WatchService`、`HeaderCtx`                     | 实现 tonic gRPC Trait，直接绑定 `KvService(Mvcc, Compactor)`、`LeaseService(Lessor)`、`WatchService(Watcher)`（单层 `try_stream!` 输出队列）、`MaintenanceService(StorageStatus)`；单一 `into_status` 映射全部错误与 `HeaderCtx` 构造 `ResponseHeader` |
| `backend`     | `ClusterSession`、`Backend`、`BackendConfig`、`AdminProbe`、`TaskGroup`                            | 校验配置并装配 FDB 会话、选主、在剩余预算内经 `Mvcc::read_head` 读取初始 `head` 与 `compact` 后集中同步初始化 `CommitTracker`/`Mvcc`/`Lessor`/`Compactor`/`Watcher`、持有 `StorageStatus` 探针、以原租期锚点执行 `confirm_leader` 并托管四个后台循环协调失主/优雅停机 |

## 3. 核心数据流（现有实践）

### 3.1 进程启动与主备接管流

1. [main.rs](../../../kubefoundation/src/main.rs) 先初始化 JSON `tracing_subscriber`，再解析 `--config <toml>`，`Config::load` 解析失败返回 `Error::Config(String)` 保留行列详情，校验失败返回 `Error::Invalid`（含 `fdb.cluster_file` 与 `publish_buffer_bytes >= page_bytes`）；`ClusterSession::open` 入口亦强制执行 `config.validate()?`。
2. `ClusterSession::open` 启动 FDB 客户端网络与数据库连接，调用 `cluster_meta::ensure_cluster_meta` 幂等初始化 `Base`、`Schema`（当前 `SCHEMA_VERSION = 15`）和 `CompactRevision`。
3. `ClusterSession::campaign` 进入 `campaign_until_leader`：通过 `observe_and_watch` 监听 `LeaderEpoch` / `LeaderHeartbeat` FDB watch，发现无主、主动卸任（`LEADER_STATE_VACANT`）、心跳停滞超过 `lease_ms` 或本进程遗留孤儿任期（`owner == self_owner && ACTIVE`）时，立即通过幂等 `ReplaySafe` 的 `try_campaign` 竞选并递增 `epoch`（孤儿任期无需等待 `lease_ms`）。
4. `Backend::open_leader` 在 `self_fence_ms` 剩余预算内仅对 `Mvcc::read_head`（`TxOp::WatchHead`）施加超时读取初始 `(head, compact)`，随后同步创建共享 `Arc<CommitTracker>`、`Mvcc::open_leader`、`Lessor::new`、`Compactor::new` 与 `Watcher::new`，再以原租期锚点执行 `election::confirm_leader` 首次续期确认，并通过 `TaskGroup` 启动 `publisher`、`reaper`、`compactor`、`renewer` 四个后台任务。
5. `main.rs` 注册四个 tonic gRPC Service 并监听 `listen.client`；任一后台任务退出或失去 leadership（`Backend::wait`）时触发 `loss_drain_timeout_ms`（250ms）快速排水停服；收到 `SIGINT`/`SIGTERM` 时触发 `graceful_drain_timeout_ms`（5s）排水并执行 `election::step_down`。

### 3.2 线性一致写路径（`Service` → `Mvcc` / `Lessor` / `Compactor`）

1. `KvService::txn` 直接调用 `mvcc.cas_txn` 并在 FDB 提交完成后立即返回（不等待 Watch 发布进度）；`LeaseService::lease_grant` 直接调用 `lessor.grant`；`KvService::compact` 直接调用 `compactor.compact`。
2. 对带非零租约的 `Put`，`prepare_cas` 将 `LeaseRecord` 非快照读并入 `try_join!`，在 `compare` 匹配确认后校验记录存在且 `revoking == false`，借由 FDB 原生 OCC 与后台 `revoke_lease_step` 互斥防孤儿键。
3. 写事务按业务语义经 `Fdb::write` / `Fdb::write_stamped` / `Fdb::write_stamped_with_hook` 或 `Mvcc::write_events` 执行：
   - **无 KV 事件写**：`put_lease`（`write_stamped` + `AtMostOnce`）、`conflict_barrier_revision`（单事务纯写冲突 `write_stamped` + `ReplaySafe`）、`compact` / `reclaim_step`（`Fdb::write`，明确指定 `WritePolicy` 与 `TxBudget`）。
   - **带 KV 事件写**（`cas_txn` 使用 `TxBudget::Op`、`revoke_lease_step` 使用 `TxBudget::batch_op()`，均采用 `WritePolicy::AtMostOnce`）：通过 `Mvcc::write_events` 与 `EventCommitHook`，在 `get_approximate_size().await` 之后、紧贴 `tx.commit()` 前通过 `on_before_commit` 登记二态 `CommitGuard`；明确未提交时经 `on_not_committed` 在 `on_error()` 退避前立即 `release()`；提交成功取回 versionstamp 后单次定型事件与单一预留计费字节 `bytes` 并 `complete` 至 `CommitTracker`。未知提交、版本戳失败或取消由活动 `CommitGuard::drop` 标 `UnknownCommit` 触发屏障恢复。
4. 写操作通过 `MvccTxn::put`（生成 mutation 前受检校验 `chunks`/`raw_len` 上限）/ `delete` / `attach` / `detach` 原子写入 `LatestRecord`、`ValueHeader` + payload 分块（`CHUNK_SIZE = 4096`）、带 `user_version = event_seq` 的分桶 `ChangeRecord`（`CHANGE_BUCKETS = 128`）、`/registry/` 原始字节前缀计数器（至多 9 个斜杠层级）以及 `(3, vs, key)` 绑定索引。

### 3.3 读路径与快路径

1. `KvService::range` 经 `to_query` 转换为 `RangeQuery` 直接调用 `Mvcc::range`。
2. `Mvcc::range` 分为三条路径：
   - **计数器快路径（`range_fast_count`）**：`revision == 0 && count_only` 且命中 `/registry/` 或深度 `<= MAX_COUNTER_DEPTH`（8）的 `/registry/<prefix>/` 时，经 `Fdb::read` 单键 O(1) 快照点查 `SUB_COUNTER`。
   - **单键点查快路径（`range_point`）**：`KeySpan::Point(key)` 单次 `Fdb::read(TxOp::Range, TxBudget::Op)` 并发执行 `get_read_version`、`tx.get(latest_key)` 与按需 `refresh_compact_revision`，共用 `resolve_read_revision` 校验 `FutureRevision`/`Compacted` 并保持 `header_revision = current`。
   - **范围扫描（`RangeScan`）**：单次 FDB 读事务受 `TxBudget::Op` (5s) 硬护栏与内层 2s / 16 批主动续扫保护，`read_batch` 首轮保持 `get_range + refresh_compact_revision` 并发（零额外 RTT）且 `remaining == 0` 时直接跳过 `read_kv` 流；历史分页余量复用 `PageCountCache`；历史版本经 `SUB_VALUE` `KeySelector::last_less_than` 定位并聚合分块（单块零拷贝 `Bytes::from_owner`）。

### 3.4 Watch 路径

1. `watcher::run_publisher` 内通过 `tokio::select!` 并列运行单一串行 `publish_loop`、常驻 `periodic_progress_loop` 与 `snapshot_loop`：
   - `publish_loop` 独占无锁 `ValueCache`，从共享 `CommitTracker` 串行执行 `poll_action -> hydrate_commit_batches`（优先命中片内最新态与 `ValueCache`，缺失键调用 `Mvcc::resolve_watch_values` / `TxOp::WatchHydrate`；瞬态失败经 `abort_drain(DirtyReason::HydrateFailed)` 交由唯一恢复路径补齐）`-> PublishGate::publish(ChangePage) -> finish_drain / advance_head / recover_dirty`；异常恢复在 `recover_dirty` 内经单事务 `conflict_barrier_revision()` 建立 `target_v`，每页先校验 `page.revision >= cursor`（否则 fail-fast `Error::Internal`）再写缓存、发布并 `advance_head`，最终调用 `finish_recovery`。
   - `periodic_progress_loop` 每 `progress_interval_ms`（`MissedTickBehavior::Skip`）在循环体内检查 `watcher.has_progress_notify_watchers()`，有订阅者时调用带任期围栏的 `mvcc.current_revision()` 并推进 `request_progress(target)`。
2. `Mvcc::change_page`（`TxOp::WatchRecover`）与 `Mvcc::sync_change_page`（`TxOp::WatchSync`）内部共用 `ChangePageRequest<'a>`，采用 `TxBudget::batch_op()` (10s) 硬护栏与全链路首组豁免的 2s 软窗口；`hydrate_revision_groups` 连续推进多个 ≤32 事件并发窗口直至耗尽、达 `page_bytes` 或后续组越过软截止，永不切分 revision 组。
3. `WatchService::watch` 采用单层 `try_stream!` 直接桥接 `watcher.stream().split()`（保留 `reading = false` 半关闭排空与取消安全的 `WatchStreamReceiver::recv` 终态错误传播）；`WatchStreamRunner` 统一 `WatcherEntry`（无 `handoff_rev`、无 `sweep_target`，全路径使用 `cur_rev.saturating_add(1).max(min_rev)`）、通过 `ProgressTracker` 解耦显式与周期进度，并统一 `create_watch`（带任期围栏 `watch_create_snapshot`）与 `handle_lagged`（复用 `catch_up_or_sync` 与 `PublishGate::replay_recent` 内联 compact 预检）。

### 3.5 租约与压缩回收流

- **持久到期索引与单步回收合并**：`Mvcc::put_lease` 在同一事务内以两次 `SetVersionstampedKey` 原子写入租约记录与到期索引。`lessor::run_reaper` 先注册 `wake.notified().enable()`，再调用 `Mvcc::find_expired_leases`：
  - 有到期或 `Revoking` 租约时，循环调用 `Mvcc::revoke_lease_step(&mut lease, ...)`：首步在同一事务内合并首批删键与状态收敛——若首轮已覆盖全部 attachment 且未触及 `page_bytes`（`!more && !truncated`），直接删除租约记录与对应索引并单事务返回 `RevokeStep::Done`；若需多页回收（`more || truncated`），则在同一事务内将记录置 `revoking = true`、把到期索引迁至 `LEASE_REVOKING_EXPIRY_MS` 并返回 `RevokeStep::Continue`（若 `Record` 缺失但索引残留则返回 `Error::DataLoss` fail-fast）。
  - 无到期项时，同一只读事务 `limit = 1` 读取最早未到期时间 `next_expiry_ms`，按 `min(next_expiry_ms - now_ms, scan_interval_ms)` 与 `wake` 信号精确等待。
- **压缩**：`Compactor::compact` 调用 `mvcc.compact` 持久化提升 `CompactRevision` 元数据，并在 `physical = true` 时唤醒 `Compactor.wake`；`compactor::run_compactor` 先注册 `notified().enable()` 再通过 `mvcc.compact_revision()`（`TxOp::CompactRevision`）检查水位推进，按 `change_buckets()` 并发调用 `mvcc.reclaim_step` 清理历史版本、`LatestRecord` 孤儿墓碑及已回收 `ChangeRecord`（每批 `mvcc.compact_batch = 64`），全部桶完成后更新 `last_reclaimed`。
