# 模块接口与依赖边界

> 来源核验状态：Rust 可见性边界由编译器规则强制；模块间细粒度访问规则主要基于现有代码组织观察（核验日期：2026-11-26）。系统组件职责与数据流见 [architecture.md](../arch/architecture.md)。

## 1. Crate 级边界

### 1.1 已确立规范与编译器约束

1. **Workspace 依赖方向**（[Cargo.toml](../../../Cargo.toml)、[README.md](../../../README.md)）：
   - `kubefoundation-proto` 不得依赖 `kubefoundation-core` 或 `kubefoundation`。
   - `kubefoundation-core` 仅依赖 `kubefoundation-proto` 及第三方基础设施库，不得依赖二进制 crate `kubefoundation`。
   - `kubefoundation` 作为应用装配层，通过 `kubefoundation_core` 公开门面启动与管理服务，不重复实现协议校验或存储逻辑。
2. **`kubefoundation-core` 门面收口**（[lib.rs](../../../kubefoundation-core/src/lib.rs)）：
   - 根模块声明 `#![deny(unreachable_pub)]`。
   - 内部子模块（`backend`、`cluster_meta`、`command`、`commit`、`compactor`、`config`、`election`、`error`、`fdb`、`layout`、`lessor`、`metrics`、`mvcc`、`rev`、`service`、`util`、`watcher`）全部为私有 `mod`，仅通过 `lib.rs` 显式 `pub use` 对外暴露最小接口集：
     - 会话与装配：`AdminProbe`、`Backend`、`ClusterSession`
     - 配置与错误：`CompactorConfig`、`Config`、`ElectionConfig`、`FdbConfig`、`MvccConfig`、`ServerConfig`、`WatchConfig`、`Error`
     - 指标注册：`register_metric_descriptions`
     - gRPC 服务：`KvService`、`LeaseService`、`MaintenanceService`、`WatchService`
3. **测试隔离边界**（[testing.md](./testing.md)）：
   - `tests/unit/main.rs` 仅保留通过 `kubefoundation_core` 公开门面进行黑盒测试的模块（如 `config.rs`），禁止为单元测试扩大公开 API。
   - 需要访问 `pub(crate)` 或模块私有项的纯逻辑单元测试（`tests/unit/{cache,commit_status,compact,election,election_observe,election_renew,error,fdb,layout,range,service,watch_change,watch_progress,watch_ring,watch_stream}.rs`）通过 `#[cfg(test)] #[path = "..."]` 挂载在所属模块下；需要独立 `#[cfg(test)]` 辅助入口时须写在独立的 `#[cfg(test)] impl ...` 块中。
   - 端到端集成测试位于独立黑盒测试目标 `tests/integrate/main.rs`（仅访问 `kubefoundation_core` 公开门面）；需要访问 `Mvcc`、`Layout`、`RevisionCodec` 等内部项的极瘦持久层契约测试挂载在 `mvcc.rs` 的 `#[cfg(all(test, feature = "fdb-tests"))] #[path = "../tests/storage/fdb.rs"] mod storage_tests;` 下。
4. **最小直接依赖原则（已确立规范）**：
   - 各 crate 的 `Cargo.toml` 仅保留自身源码直接使用的依赖；不直接使用的依赖必须清理，禁止保留冗余传递声明。

## 2. `kubefoundation-core` 内部模块访问边界（现有实践）

| 模块 | 访问范围与允许的依赖方向 |
|---|---|
| `rev` | 纯值类型与算术转换（`CommitVersion`、`RevisionCodec`），不依赖 `fdb`、`mvcc`、`service` 或 Tokio |
| `util` | 无业务状态纯工具（`continue_key`、`fnv1a32`、`now_ms`、`BG_RETRY_BACKOFF`、`wait_flag`、`run_until_stop`），供各层共用 |
| `error` | 定义领域错误 `Error`、`Error::is_transient`、FDB 错误转换与错误码判定（`FdbError`）及 key 摘要脱敏；不依赖 `tonic::Status` |
| `layout` | 只依赖 `rev`、`Error`、`bytes`、`serde`、`bincode` 与 `foundationdb::tuple::{Subspace, Versionstamp}`；内部通过私有 `encode_fixed`/`decode_fixed`/`unpack_vs10` 收口编码并维护 Tuple 键长校验（`check_key_len` / `check_bound_len` / `encoded_key_len`）与 `ValueHeader::validate` 结构不变量校验，保留全部语义校验；不持有 `Database`/`Transaction`，不执行异步 I/O，不依赖 `fdb` 或 `command` |
| `command` | 仅定义 `service`、`commit` 与 `mvcc`/`watcher` 之间的纯内部领域 DTO（`KeyValue`、`Event`、`EventType`、`RangeQuery`、`CasTxn`、`ChangePage`、`WatchCreate`、`WatchFilter`、`KeySpan` 等）及事件分页与载荷字节估算辅助，不依赖 `kubefoundation-proto` |
| `commit` | 仅依赖 `command` 与 Tokio 同步原语（不依赖 `metrics`、`fdb`、`mvcc` 或 `watcher`）；定义恢复协议类型 `DirtyReason`，`CommitTracker` 维护写方与 `watcher::publisher` 之间的提交序、`EventBytes` 分页预算及载荷、含事件数组容量的驻留计费和 `in_publish`、带 64 槽屏障掩码的二态 `CommitGuard`、统一推进目标 `progress_target`（`request_progress`）、锁内水位 `local_committed_max` 与单消费者 `pending_dirty` / `dirty_barrier_slots` 恢复状态机 |
| `metrics` | 集中定义 Prometheus 指标名、纯打点固定基数标签枚举（含 `TxCounters`、`TxOutcome`、`RetryReason`、`ReclaimOutcome`、`ReapOutcome`）及预注册上报辅助；仅 `metrics/watch` 单向依赖 `commit::DirtyReason` 做标签映射与预注册，零依赖 `fdb`、`foundationdb`、`mvcc`、`watcher` 或 `election` |
| `fdb` | 唯一封装 `foundationdb` 网络启动、`Database` 持有、`Tx`（显式封装全部读写原语并用 `AtomicUsize` 统计批处理预算及按需检查的事务大小，跳过 `TxnCas`、`LeaseGrant` 和逻辑 `Compact` 的逐操作累加，统一原语成本函数、`FDB_BATCH_TX_BYTES` 软预算）、`TxOp`（及其事务大小采样策略 `tracks_approx_size`） / 私有 `TxGuard` / `TxBudget`（`Op` 5s 与 `Deadline` + `batch_op()` 10s）/ `WritePolicy` / `StampedWrite`（`Skipped` 与 `Committed`）/ `CommitHook` 与统一读写驱动 `Fdb::read` / `Fdb::write` / `Fdb::write_stamped` / `Fdb::write_stamped_with_hook`、原生 `on_error()` 重试、客户端健康/忙碌度采样并重导出查询选项 |
| `cluster_meta` | 依赖 `fdb`、`layout`、`rev`、`metrics`、`Error`，负责 `Base` / `Schema` / `CompactRevision` 引导，并封装共享的 `ClusterDb`（`db`、`layout`、`codec`） |
| `election` | 依赖 `fdb`、`layout`、`metrics`、`config`、`util`、`Error`（不直接导入 `foundationdb`）；内部包含 `fence`（`LeaderFence` 单一围栏事实源，含写冲突 `check` 与零冲突快照读 `check_read`）、`campaign`（幂等 `ReplaySafe` `try_campaign`）、`observe`（用 `Observation` 维护任期、心跳序号和上次进展时间，含孤儿任期立即回收）与 `renew`（`confirm_leader` 与 `run` 续期循环合并）；不依赖 `mvcc` 及以上层 |
| `mvcc` | 纯存储层；依赖 `cluster_meta`、`commit`、`election::LeaderFence`、`fdb`、`layout`、`metrics`、`rev`、`command`、`config::{MAX_MAX_REQUEST_BYTES, MvccConfig}`、`util`、`Error`（不依赖 `WatchConfig`、`watcher`、`foundationdb` 或 `kubefoundation-proto`）；在 `Mvcc::range` / `Mvcc::cas_txn` 入口（开事务前）内聚 `validate_range` / `validate_cas` 键长和 Put 值大小上限校验，单次最大 Put 的 FDB 预算由边界测试验证（对外仅向 `service::watch` 重导出 `check_bound_len`），包含 `cache`（`MvccCache`、`CacheWritePolicy`、`CachePrefetch`）、`write`（`write_events` 与 `MvccTxn`）、`kv`、`range`（`range_point` / `range_list` / `range_page` / `range_count` 及统一 `scan<S: Sink>` + `scan_window` + `RowFeed`）、`value`（`LivePrefetch`、`Speculation` 、`read_version` 与 `read_historical`）、`counter`、`lease`（`put_lease`、带 `fence_read` 的 `find_expired_leases`、接收不透明 `ExpiredLease` 的单步合并 `revoke_lease_step`）、`watch_head`（围栏快照与恢复屏障）、`change_log`（区间互斥加载与前缀发布）、`change`（`ChangeCursor`、日志扫描与同事务水合，窗口内按键和提交版本复用前值）与 `compact`（按键合并历史回收与墓碑清理的 `ReclaimBatch`、带 `fence_read` 的 `compact_revision` / `compact_subranges` 与 `reclaim_step`），对外提供带围栏的 `status` 并通过中立 `command::ChangePage` 与 `mvcc::ChangeCursor` 向 `watcher` 暴露历史回读 |
| `lessor` | 租约调度层；仅依赖 `mvcc` 公开门面、`metrics`、`config`、`util`、`Error`（禁止直接访问 `fdb`、`layout`、`compactor` 或 `watcher`）；无内存租约表，仅通过 `reaper` 与 `Notify` 驱动到期扫描与单步回收 |
| `compactor` | 物理回收调度层（`Compactor` 结构体）；仅依赖 `mvcc` 公开门面、`metrics`、`config`、`util`、`Error`（禁止直接访问 `fdb`、`layout`、`rev`、`lessor` 或 `watcher`），通过按行计费 `RowPacer` 驱动回收并维护 `reclaimed` 进度通道支撑 `physical = true` 阻塞等待 |
| `watcher` | Watch 调度与扇出层；仅依赖 `mvcc` 公开门面、`commit`、`command`、`metrics`、`config`、`util`、`Error`（禁止直接访问 `fdb`、`layout`、`rev`、`kubefoundation-proto`、`tonic`、`lessor` 或 `compactor`）；`watcher.rs` 持有 `PageRing`（`ring.rs`）、全局追赶信号量 `sync_sem`、旁路周期水位通道 `periodic_tx`、独立 `stop` / `drain` 信号及共享协议类型（`StreamMsg`、`StreamCmd`、`SessionError`），内部呈严格 DAG 划分为 `ring`（按事件数组容量与载荷计费的共享环、锁外释放被驱逐页及按序单步回放 `locate_replay` / `poll_replay`）、`output`（`OutQueue` / `OutQueueSender` 与取消安全的 `WatchStreamReceiver`）、`state`（`WatcherMode::{Synced, Replaying, Syncing}`、`WatcherEntry` 与守恒全局指标的 `StreamState`）、`progress`（手动 `ProgressTracker`）、`sync`（`ReplayQueue`、带轮转公平 `take_ready` 的 8 槽有界 `SyncPool`）、`background`（命令状态机与后台轮询）、`stream`（每流单任务 `WatchSession`、统一追赶决策 `catch_up_watcher`、空页快路径与页面分发）与 `publisher`（同步串行 `publish_loop` + 常驻 `periodic_progress_loop` + `snapshot_loop`） |
| `service` | gRPC 协议适配层，向 `kubefoundation` 暴露四个 `pub` Service 结构体：`KvService` 持有 `Arc<Mvcc>`、`Arc<Compactor>` 与 `max_request_bytes`，`LeaseService` 持有 `Arc<Lessor>`，`WatchService` 持有 `Arc<Watcher>`，`MaintenanceService` 持有 `Arc<Mvcc>`；禁止直接访问 `fdb`、`layout` 或 `rev` |
| `backend` | 唯一协调校验配置并启动 `Fdb`、`cluster_meta`（`ClusterDb`）、`election`、`Mvcc`、`Lessor`、`Compactor`、`Watcher`、`AdminProbe(Fdb)` 与 `TaskGroup` 后台任务（`publisher`、`reaper`、`compactor`、`renewer`）的装配模块。服务调用方在运行和优雅排水期间持续轮询 `Backend::wait`，退出时调用 `Backend::shutdown` 收集剩余任务并卸任。 |
