# 系统架构与模块依赖方向

> 来源核验状态：基于当前仓库源码与构建清单整理（核验日期：2026-11-19）；尚未经外部架构文档或静态依赖检查脚本交叉确认。

## 1. 系统定位与三层 Workspace 结构

KubeFoundation 是面向 **Kubernetes v1.35.5** 的 etcd v3.6.5 KV 协议子集实现，以 **FoundationDB（7.3.x）** 作为唯一持久化与线性一致性协调底座（见 [README.md](../../../README.md) 与 [Cargo.toml](../../../Cargo.toml)）。

### 已确立结构（Cargo Workspace）

| Crate                                                            | 职责                                                                                                                 | 对外与工作区依赖                                                                                                                                              |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [kubefoundation-proto](../../../kubefoundation-proto/Cargo.toml) | 编译并导出 vendored etcd v3.6.5 Protobuf / gRPC 定义（`authpb`、`etcdserverpb`、`mvccpb`）                           | `prost`、`tonic`、`tonic-prost`（构建期：`tonic-prost-build`、`protoc-bin-vendored`、`anyhow`）                                                               |
| [kubefoundation-core](../../../kubefoundation-core/Cargo.toml)   | FDB 事务执行、MVCC 存储布局、Revision 编解码、主备选主与 fencing、租约内存表与批量回收、物理压缩、Watch 缓存、应用编排、指标采集与 gRPC Service 实现 | `kubefoundation-proto`、`foundationdb`、`tokio`、`tonic`、`bincode`、`serde`、`toml`、`bytes`、`futures`、`thiserror`、`tracing`、`metrics`、`async-stream`、`getrandom` |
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
| `util`        | `continue_key`、`fnv1a32`、`fnv1a64`、`now_ms`、`wait_flag`、`sleep_or_stop`、`run_until_stop`       | 跨模块纯工具：半开区间键构造、FNV-1a 32/64 位哈希、毫秒时间戳、异步停止信号与任务运行器                                                           |
| `metrics`     | `TxOp`、`TxOutcome`、`ReclaimOutcome`、`ReapOutcome`、`register_metric_descriptions`              | Prometheus 指标名常量、有限基数标签枚举、元数据描述与各子系统打点辅助                                                                            |
| `fdb`         | `Fdb`、`Tx`、`TxGuard`、`WriteTx`、`StepOutcome`、`TxBudget`、`WritePolicy`、`start`              | 引导 FDB 网络线程、持有 `Arc<Database>`、统一事务预算（`SinglePoint` 固定 5s / `Unbounded`）、可重试读执行器 `Fdb::read` 与单步写事务驱动 `WriteTx::step` |
| `rev`         | `CommitVersion`、`RevisionCodec`                                                                   | FDB 10 字节 Versionstamp 与 etcd 64-bit `revision` 之间的无损映射                                                                                |
| `layout`      | `Layout`、`*Record`、`ValueHeader`                                                                 | 6 个子空间的 Tuple key 打包/解包与 `bincode` 定长整型编码（与 FDB 网络执行解耦）                                                                 |
| `cluster_meta`| `ClusterDb`、`ensure_cluster_meta`                                                                 | 集群 `Base`、`Schema` 与 `CompactRevision` 元数据幂等初始化校验，以及共享 `(Fdb, Layout, RevisionCodec)` 上下文封装                            |
| `command`     | `KeyValue`、`Event`、`CasTxn`、`RangeQuery`、`ChangePage`、`ChangePageLimit`、`WatchCreate`、`WatchFilter`、`KeySpan` | 服务层与执行/Watch 层之间的纯内部领域模型（无 proto 别名）及 Watch 匹配/事件字节估算常量与辅助                                              |
| `election`    | `Leadership`、`LeaderFence`、`campaign_until_leader`、`confirm_leader`、`renew_loop`、`step_down`  | 基于 FDB meta key 的单集群主备选主（`try_campaign` 经 `WriteTx::step` 与固定 5s `resolve_campaign`）、租约续期循环（`renew_loop`）、自围栏（`self_fence_ms`）、`LeaderEpoch` 围栏校验（`fence`）与主动卸任 |
| `mvcc`        | `Mvcc`、`WriteSpec`、`MvccTxn`、`CommitStatus`、`CommitBatch`、`PendingEvent`、`StorageStatus`、`RevokeStep` | 纯存储层：`read_head` + 同步 `open_leader`、统一写管线 `Mvcc::write`（`WriteSpec`、`AtMostOnce`/`Idempotent`）、单事务多事件 `user_version`、`CommitStatus` 登记与提交后批封装、CAS、分页 Range、计数器、Change 分页、Lease 读写与参数化 `revoke_page`、Compact/Reclaim 与只读状态探针 |
| `lessor`      | `Lessor`、`run_reaper`、`run_reconcile`                                                            | 租约领域层：内存 `LeaseTable`（`leases`、`expiry` 堆、单调 `generation`、有界 `recently_deleted`）、通过 `Mvcc::load_all_leases` 统一恢复与周期对账、`lease.revoke_page_bytes` 字节预算与 `reaper` 事件驱动批量回收 |
| `compactor`   | `CompactorWake`、`wake_channel`、`run`                                                             | 物理回收调度任务：响应物理压缩唤醒或定时推进，按 `change_buckets()` 并发驱动 `Mvcc::reclaim_step`                                                |
| `watcher`     | `Watcher`、`PublishGate`、`SessionRegistry`、`Session`、`ValueCache`、`run_publisher`               | 单 leader 内单一串行发布者 `publish_loop`（微批聚合、`ValueCache` 命中与 `resolve_watch_values` 补读、`ChangePage` 广播、异常 `Recover` 屏障回放与 `AdvanceProgress`）、`PublishGate`/`SessionRegistry` 显式锁边界及并发 `snapshot_loop`；各会话在 `forward` 私有状态中管理 `Syncing`/`Synced` 交接与 `Lagged` 降级重同步 |
| `apply`       | `Applier`                                                                                          | 应用编排层：仅依赖 `mvcc`、`lessor`、`compactor`、`command`、`Error`；转发 `range` / `grant` / `compact`（含唤醒 `compactor`）；`txn` 直接调用 `mvcc.cas_txn` 并在 FDB 提交完成后立即返回，不等待 Watch 发布推进 |
| `service`     | `KvService`、`LeaseService`、`MaintenanceService`、`WatchService`、`HeaderCtx`                     | 实现 tonic gRPC Trait，校验并转换 etcd API 子集与内部 `command`、映射 `Error -> tonic::Status`、通过 `HeaderCtx` 统一构造 `ResponseHeader`         |
| `backend`     | `ClusterSession`、`Backend`、`BackendConfig`、`AdminProbe`、`TaskGroup`                            | 装配 FDB 会话、选主、经 `Mvcc::read_head` 读取初始 `head` 与 `compact` 并创建共享 `Arc<CommitStatus>`、同步初始化 `Mvcc::open_leader` 与 `Watcher::new`、恢复 `Lessor`、构造 `Applier`、持有 `StorageStatus` 探针、托管五个后台循环并协调失主/优雅停机 |

## 3. 核心数据流（现有实践）

### 3.1 进程启动与主备接管流

1. [main.rs](../../../kubefoundation/src/main.rs) 解析 `--config <toml>`，`Config::load` 校验配置。
2. `ClusterSession::open` 启动 FDB 客户端网络与数据库连接，调用 `cluster_meta::ensure_cluster_meta` 幂等初始化 `Base`、`Schema`（当前 `SCHEMA_VERSION = 13`）和 `CompactRevision`。
3. `ClusterSession::campaign` 进入 `campaign_until_leader`：通过 `observe_and_watch` 监听 `LeaderEpoch` / `LeaderHeartbeat` FDB watch，仅在无主、主动卸任（`LEADER_STATE_VACANT`）或心跳停滞超过 `lease_ms` 时通过 `try_campaign` 递增 `epoch` 抢主（遇 `maybe_committed` 进入固定 5s 墙钟上限的 `resolve_campaign`）。
4. `Backend::open_leader` 在 `self_fence_ms` 剩余预算内先经 `Mvcc::read_head` 一次线性读取初始 `(head, compact)`，再创建共享 `Arc<CommitStatus>` 与 `StorageStatus`，同步初始化 `Mvcc::open_leader`、异步恢复 `Lessor::recover(..., config.lease)` 并同步构造 `Watcher::new`（复用同一 `head` 与 `CommitStatus`），随后执行 `election::confirm_leader` 首次续期确认，构建 `Applier` 并通过 `TaskGroup` 启动 `publisher`、`reaper`、`reconcile`、`compactor`、`renewer` 五个后台任务。
5. `main.rs` 注册四个 tonic gRPC Service 并监听 `listen.client`；任一后台任务退出或失去 leadership（`Backend::wait`）时触发 `LOSS_DRAIN_TIMEOUT`（250ms）快速排水停服；收到 `SIGINT`/`SIGTERM` 时触发 `GRACEFUL_DRAIN_TIMEOUT`（5s）排水并执行 `election::step_down`。

### 3.2 线性一致写路径（`Applier` → `Mvcc::write`）

1. `KvService::txn` / `LeaseService::lease_grant` 经校验转换后进入 `Applier::txn` / `Applier::grant`。
2. `Applier::txn` 直接调用 `mvcc.cas_txn` 并在提交完成后立即返回（不等待 Watch 发布进度）；对带非零租约的 `Put`，`prepare_cas` 将 `LeaseRecord` 非快照读并入 `try_join!`，在 `compare` 匹配确认后校验记录存在且 `revoking == false`，借由 FDB 原生 OCC 与后台 `mark_lease_revoking` 互斥防孤儿键。
3. `Mvcc::write` 以 `WriteSpec` + `WriteTx::step` 统一驱动写事务协议并消费 `StepOutcome`：
   - `AtMostOnce`（`cas_txn`、`put_lease`、`compact`）：采用 `TxBudget::SinglePoint`（6 次重试总预算固定 5s），仅在 `prepare` 失败或 `commit()` 返回 `is_retryable_not_committed()` 时重试；遇 `StepOutcome::CommitUnknown`（`is_maybe_committed()` 或 `get_versionstamp().await` 失败或超时），绝不重放且按 `in_commit` 标记 `NeedBarrier`（未知提交），直接返回 `Error::Timeout`。
   - `Idempotent`（`mark_lease_revoking`、`delete_lease`、`revoke_page`、`reclaim_step`）：遇 `is_retryable()` 允许重试；`revoke_page` 在 `commit()` 成功后遇 `StepOutcome::CommitUnknown`（如读取 `versionstamp` 失败）不重放业务写，仅丢弃本次 `CommitGuard` 并靠 `NeedBarrier` 兜底恢复。
4. 写操作通过 `MvccTxn::put` / `delete` / `attach` / `detach` 原子写入 `LatestRecord`、`ValueHeader` + payload 分块（`CHUNK_SIZE = 4096`）、带 `user_version = event_seq` 的分桶 `ChangeRecord`（`CHANGE_BUCKETS = 128`）、`/registry/` 计数器以及 `(3, vs, key)` 绑定索引。首次 `commit()` 前以 `max(max_revision(rv), local_committed_max) + 1` 冻结 `InflightSlot` 下界；提交成功后更新 `local_committed_max` 并锁外预计算字节后通过 `CommitGuard::complete` 写入 `CommitStatus`（四条移除/丢弃路径均在锁外释放 `CommitBatch`）。
5. FDB 明确返回 `is_retryable_not_committed()` 时，`CommitGuard::set_in_commit(false)` 在进入原生 `on_error()` 退避前立即移除旧尝试的 inflight 水位并唤醒发布者；下一次尝试重新登记。未知提交、版本戳失败与提交中的取消仍由活动 guard 标记 `NeedBarrier`。

### 3.3 读路径与 `/registry/` 计数快路径

1. `KvService::range` 经 `to_query` 转换为 `RangeQuery`，由 `Applier::range` 转发至 `Mvcc::range`。
2. `Mvcc::range` 先检测 `fast_path_counter`：当 `revision == 0 && count_only` 且起止区间为 `/registry/<prefix>/` 到 `/registry/<prefix>0` 时，直接快照读取 `SUB_COUNTER` 键，免扫描返回计数。
3. 否则进入 `RangeScan`：跨批复用同一 `(read_revision, header_revision)`，通过 `Fdb::read` 分批扫描 `SUB_LATEST`（`mvcc.scan_batch = 256`，并发度 `mvcc.scan_concurrency = 8`）；若键最新版本高于 `read_revision`，回退到 `SUB_VALUE` 用 `KeySelector::last_less_than` 定位历史版本并聚合分块（单块直接 `Bytes::from_owner` 零拷贝）。

### 3.4 Watch 路径

1. `watcher::run_publisher` 内通过 `tokio::select!` 并列运行单一串行 `publish_loop` 与周期采样的 `snapshot_loop`：`publish_loop` 从共享 `CommitStatus` 串行执行 `drain_ready -> Watcher::hydrate_commit_batches（优先命中基于 (Bytes, mod_revision) 的独占内存 ValueCache，缺失键调用 Mvcc::resolve_watch_values / TxOp::WatchHydrate 按 batch.revision 校验压缩水位回读）-> PublishGate::publish(ChangePage) -> finish_drain / AdvanceProgress / Recover`；空闲 `WatchProgressRequest` 由 `SessionControl::progress` 执行单次纯 GRV `mvcc.current_revision()` 后经 `Watcher::request_progress(target)` 通知发布者；`snapshot_loop` 按 `poll_interval_ms` 周期上报缓冲与水合中的 `draining_oldest_committed_at` 滞后。
2. `Mvcc::change_page`（`TxOp::WatchRecover`）与 `Mvcc::sync_change_page`（`TxOp::WatchSync`）先以 `cached_compact_revision()` 快速拒绝已压缩请求，扫描阶段在同一 FDB 快照下与 `CHANGE_BUCKETS` 并发分桶读取同步校核 `Meta::CompactRevision`，按 `(commit, user_version)` 排序后直接从 FDB 读取 `ValueHeader` 与分块，触发 `page_bytes = 1 MiB` 上限后继续读完当前 revision 剩余事件再于 revision 边界截断并封装为 `ChangePage`。
3. `WatchService::watch` 为每条双向流创建 `Watcher::session`：`forward` 协程独占会话 `handles`/`pending_progress`/`local_head` 与 `page_rx` 订阅；`start > local_head` 在 `SessionRegistry` 与 `PublishGate` 注册为 `Synced` 直接消费广播页，落后则优先通过 `PublishGate::replay_recent` 尝试有界 `recent` 缓冲，不命中或缺少 `prev_kv` 时由 `sync_task` 直读 FDB 追平后无全局锁交接；慢消费遇到 `RecvError::Lagged` 时原地降级回 `Syncing` 追赶，仅真实压实越界返回 `Canceled(compact_revision)`。

### 3.5 租约与压缩回收流

- **事件驱动租约回收**：`lessor::run_reaper` 监听内存 `expiry` 堆与 `wake` 信号；租约到期时持锁置 `Phase::Revoking`，先调用 `Mvcc::mark_lease_revoking` 将持久化 `LeaseRecord.revoking` 置为 `true`（借由 FDB OCC 拒绝后续及冲突在途写入），随后以 `lease.revoke_batch`（默认 `1000`）与 `lease.revoke_page_bytes`（默认 `1 MiB`）循环调用 `Mvcc::revoke_page` 同事务批量删除存活绑定键（共享同一 `revision` 与递增 `user_version`，残留无效索引仅清理绑定项）并推进 `committed`，排空后调用 `mvcc.delete_lease` 删除租约记录并记入有界 `recently_deleted`。
- **周期对账**：`lessor::run_reconcile` 按 `lease.reconcile_interval_ms`（默认 `60_000` ms）全扫 `LEASE_KEY_RECORD`：采纳 FDB 中遗漏的租约并唤醒 `reaper`（遇到持久化 `revoking == true` 时忽略时钟偏差直接调度立即续收；跳过 `recently_deleted` 降低内存回插概率），对 `generation <= snapshot_gen` 且仍为 `Active` 但 FDB 缺失的项报错 `DataLoss` fail-fast。
- **压缩**：`Applier::compact` 调用 `mvcc.compact` 持久化提升 `CompactRevision` 元数据，并在 `physical = true` 时唤醒 `CompactorWake`；`compactor::run` 按唤醒或 `compactor.interval_ms`（默认 `300_000` ms）检查水位推进，按 `change_buckets()` 并发调用 `mvcc.reclaim_step` 清理历史版本、`LatestRecord` 孤儿墓碑及已回收 `ChangeRecord`（每批 `mvcc.compact_batch = 64`）。
