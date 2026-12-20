# 系统架构与模块依赖方向

> 来源核验状态：基于当前仓库源码与构建清单整理（核验日期：2026-11-26）；尚未经外部架构文档或静态依赖检查脚本交叉确认。

## 1. 系统定位与三层 Workspace 结构

KubeFoundation 是面向 **Kubernetes v1.35.5** 的 etcd v3.6.5 KV 协议子集实现，以 **FoundationDB（7.3.x）** 作为唯一持久化与线性一致性协调底座（见 [README.md](../../../README.md) 与 [Cargo.toml](../../../Cargo.toml)）。

### 已确立结构（Cargo Workspace）

| Crate                                                            | 职责                                                                                                                 | 对外与工作区依赖                                                                                                                                              |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [kubefoundation-proto](../../../kubefoundation-proto/Cargo.toml) | 编译并导出 vendored etcd v3.6.5 Protobuf / gRPC 定义（`authpb`、`etcdserverpb`、`mvccpb`）                           | `prost`、`tonic`、`tonic-prost`（构建期：`tonic-prost-build`、`protoc-bin-vendored`、`anyhow`）                                                               |
| [kubefoundation-core](../../../kubefoundation-core/Cargo.toml)   | FDB 事务执行、MVCC 存储布局、Revision 编解码、主备选主与 fencing、租约持久到期索引与批量回收、物理压缩、提交桥与 Watch 发布、指标采集与 gRPC Service 实现 | `kubefoundation-proto`、`foundationdb`、`tokio`、`tonic`、`bincode`、`serde`、`toml`、`bytes`、`futures`、`thiserror`、`tracing`、`metrics`、`async-stream`、`getrandom`、`quick_cache` |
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
| `config`      | `Config`、`FdbConfig`、`ElectionConfig`、`MvccConfig`、`CompactorConfig`、`WatchConfig`、`ServerConfig` | 加载并校验 TOML 配置（`cluster_id`、`listen.*`、`fdb.*`、`election.*`、`mvcc.*`、`compactor.*`、`lease.*`、`watch.*`、`server.*`） |
| `error`       | `Error`、`Error::is_transient`                                                                     | 领域错误定义、瞬态错误统一判定、FDB 错误码常量（`NOT_COMMITTED`、`TRANSACTION_TIMED_OUT`）及 key 摘要脱敏                                      |
| `util`        | `continue_key`、`fnv1a32`、`now_ms`、`BG_RETRY_BACKOFF`、`wait_flag`、`run_until_stop` | 跨模块纯工具：半开区间键构造、FNV-1a 32 位哈希、毫秒时间戳、统一后台退避与 fail-closed 异步布尔通知/任务运行器                                  |
| `metrics`     | `TxOutcome`、`TxCounters`、`RetryReason`、`ReclaimOutcome`、`ReapOutcome`、`register_metric_descriptions` | Prometheus 指标名常量、纯打点有限基数标签枚举、元数据描述与各子系统打点辅助（单向观察业务，`metrics/watch` 单向引用 `commit::DirtyReason`，零依赖 `fdb`） |
| `fdb`         | `Fdb`、`Tx`、`TxOp`、`TxBudget`、`FDB_BATCH_TX_BYTES`、`WritePolicy`、`WriteStep`、`StampedWrite`、`CommitHook`、`timeout_opt`、`start` | 引导 FDB 网络线程（`client_threads > 1` 或显式配置 `external_client_library` 时启用外部库多客户端线程连接池，`client_tmp_dir` 全模式生效并校验）、轮询持有 `Arc<[Database]>`、`Tx` 显式收口全部读写原语并内置 `AtomicUsize` 同步事务字节记账与统一原语成本函数（`FDB_BATCH_TX_BYTES = 4 MiB` 软预算 + 提交前 `FDB_MAX_TX_BYTES = 9.5 MB` 硬护栏）、拥有 `TxOp` 及其大小采样策略、二变体时间预算（`Op` 5s / `Deadline` + `batch_op()` 10s，创建时一次性 FDB timeout，`run_at` 保真确定性业务错误）、统一读写驱动 `Fdb::read` / `Fdb::write` / `Fdb::write_stamped` / `Fdb::write_stamped_with_hook`（`StampedWrite::{Skipped, Committed}` 明确区分跳过提交与已提交版本戳、显式只读结构引用 `ctx: &C`、提交成功后不反悔超时、零动态分发 `CommitHook`） |
| `rev`         | `CommitVersion`、`RevisionCodec`                                                                   | FDB 10 字节 Versionstamp 与 etcd 64-bit `revision` 之间的无损映射（`to_commit` 非负断言与 47-bit 版本差含 `+1` 余量 fail-fast 保护）           |
| `layout`      | `Layout`、`*Record`、`ValueHeader`、`check_key_len`、`check_bound_len`、`encoded_key_len`    | 6 个子空间的 Tuple key 打包/解包、Tuple 键长（`MAX_KEY_BYTES = 8192`，游标放行 `+2`），以及定长 helper 封装的 `bincode` 编解码（`ValueHeader::validate` 统一校验 `LatestRecord` 与 `SUB_VALUE` chunk0 结构不变量，保留全部语义与 `user_version` 校验，与 `fdb`/`command` 解耦） |
| `cluster_meta`| `ClusterDb`                                                                                        | 集群 `Base`、`Schema` 与 `CompactRevision` 元数据幂等初始化校验及共享 `(Fdb, Layout, RevisionCodec)` 上下文封装 |
| `command`     | `KeyValue`、`Event`、`CasTxn`、`RangeQuery`（`Point` / `List` / `Page` / `Count`）、`ChangePage`、`WatchCreate`、`WatchFilter`、`KeySpan` | 服务层与执行/Watch 层之间的纯内部领域模型（无 proto 别名）及 Watch 匹配/事件字节估算常量与辅助 |
| `commit`      | `CommitTracker`、`CommitGuard`、`CommitBatch`、`CommitAction`、`DirtyReason`       | 写路径与 Watch 发布者之间的共享提交桥：单锁原子管理 `inflight`、`buffered`（单一预留计费 `bytes` 与 `in_publish`、`complete_batch` 唯一判脏 `BufferOffload`）、带 64 槽屏障掩码的二态 `CommitGuard`、`ordered_head`、`barrier_floor`、单一进度水位 `progress_target`（`request_progress`）、`local_committed_max`、仅由写入方或进度请求唤醒的单消费者 `pending_dirty` / `dirty_barrier_slots`、`WaitUntil` 与 `advance_head` |
| `election`    | `Leadership`、`LeaderFence`、`campaign_until_leader`、`confirm_leader`、`run_renewer`、`step_down`  | 基于 FDB meta key 的单集群主备选主（复用 `Layout` 预编码的任期和心跳键，共享 `read_election_state`、幂等 `ReplaySafe` `try_campaign` 与 `observe_and_watch` 孤儿任期立即回收）、合并后的 `renew.rs` 续期确认与后台循环（`run_renewer`）、自围栏（`self_fence_ms`）、`LeaderEpoch` 读写围栏校验（写冲突 `LeaderFence::check`、零冲突快照读 `LeaderFence::check_read` 与 `util::wait_flag`）与主动卸任 |
| `mvcc`        | `Mvcc`、`MvccTxn`、`ChangeCursor`、`ReclaimStep`、`RevokeStep`、`ExpiredLease`、`ExpiredLeases`                                    | 纯存储层：`read_head` + 同步 `open_leader`、双层 `MvccCache`（三态 `CacheWritePolicy::{FillValue, HintOnly, EvictOnly}` + 无 TOCTOU 原子预取 `LivePrefetch`）、共享旁路驱动 `AuxFuture`/`race_aux` 与统一行解析 `row_version`/`live_value`、全只读入口 `fence_read` 任期围栏（含 `status`/`current_revision`/`watch_create_snapshot`/`compact_revision`/`find_expired_leases`）、按 64 槽位精准写冲突的 `conflict_barrier_revision(barrier_slots)`、带事件写入口 `write_events`（`AtMostOnce` + `EventCommitHook` + 紧凑键值零拷贝共享）、CAS（仅在选中分支校验非零租约、失败 `else-get` `FillValue`、`prev_kv` `EvictOnly`）、全路径 `LeaderEpoch` 快照读围栏的 `Mvcc::range`（单键 `range_point` `FillValue`、O(1) `range_fast_count`、统一 `scan<S: Sink>` + `scan_window` + `RowFeed` 分片预取 + 分页计数缓存 `page_counts` + 批量扫描 `HintOnly` 防缓存污染）、跨分页仅保留未水合 `RevisionGroup`（`ChangeCursor`）并在水合前按 `ChangeRecord` 体积元数据进行条数与字节双约束装箱、经 `64 MiB` 互斥授权区间 singleflight `ChangeLogCache` 与 `ValueCache` 加速的单流 `change_page` / `sync_change_page`、按 32 键小窗流水执行并受事件页与 `FDB_BATCH_TX_BYTES` 双预算约束的 `revoke_lease_step` 与基于 `compact_subranges` 分片且受 `FDB_BATCH_TX_BYTES` 预算约束的 Compact/Reclaim |
| `lessor`      | `Lessor`、`run_reaper`                                                                             | 租约调度层（无内存镜像表、不依赖 `layout`）：同步构造 `Lessor::new`，`grant` 写入后发 `Notify` 提示；`reaper` 查 FDB 到期索引驱动 `revoke_lease_step(lease, ...)` 并按最近未到期时间精确睡眠 |
| `compactor`   | `Compactor`、`run_compactor`                                                                       | 物理回收调度层：`Compactor::new`、`Compactor::compact(revision, physical)`（`physical = true` 唤醒并等待 `reclaimed >= revision`）、`compactor::run_compactor` 先注册 `notified().enable()` 再按 `compact_subranges` 分片经按行计费 `RowPacer`（滞后越过 `interval_ms / 2` 时自适应放行交由 FDB `PriorityBatch` 反压）并发驱动 `Mvcc::reclaim_step` |
| `watcher`     | `Watcher`、`PageRing`、`WatchStreamReceiver`、`ProgressTracker`、`run_publisher` | `Watcher` 持有按字节限额的共享环形缓冲 `PageRing`（`RwLock<RingInner>` + 锁外释放被驱逐页 + `watch::Sender<u64>`）、全局追赶信号量 `sync_sem`、旁路周期水位 `periodic_tx` 及独立客户端 `drain` 与后台 `stop` 信号；内部拆分为 `ring`/`output`/`state`/`progress`/`sync`/`background`/`stream`/`publisher` 严格 DAG；单 leader 内 `tokio::select!` 并列运行串行 `publish_loop`（按 `DirtyReason` 分流只读 `current_revision` 与 64 槽 `conflict_barrier_revision(barrier_slots)` 恢复）、常驻 `periodic_progress_loop` 与 `snapshot_loop`；每流单一 `WatchSession` 任务按有界轮次优先处理入站命令、统一 `catch_up_watcher` 追赶决策、按 `seq` 单步推进的环内历史回放（`WatcherMode::Replaying` + `ReplayQueue`）、含空页快路径的实时环消费、带 `ring_start_rev` 终点钳位与轮转公平 `take_ready` 的有界 8 槽 `SyncPool`、双槽手动 `ProgressTracker` 及取消安全 `WatchStreamReceiver` |
| `service`     | `KvService`、`LeaseService`、`MaintenanceService`、`WatchService`、`HeaderCtx`                     | 实现 tonic gRPC Trait，在入口校验 protobuf 请求形状、空键/键相等性与 `server.max_request_bytes`（超限返回 `InvalidArgument("etcdserver: request is too large")`；Watch 入口另做游标键长校验，KV 键长与事务预算统一由 `mvcc` 开事务前校验），直接绑定 `KvService(Mvcc, Compactor)`、`LeaseService(Lessor)`、`WatchService(Watcher)`、`MaintenanceService(Mvcc)`；单一 `into_status` 映射全部错误与 `HeaderCtx` 构造 `ResponseHeader` |
| `backend`     | `ClusterSession`、`Backend`、`AdminProbe`、`TaskGroup`                                             | 校验配置并装配 FDB 会话、选主、在剩余预算内经 `Mvcc::read_head` 读取初始 `head` 与 `compact` 后集中同步初始化 `CommitTracker`/`Mvcc`/`Lessor`/`Compactor`/`Watcher`、直接持有 `Fdb` 的 `AdminProbe`（`health_check` 与 `sample_client_metrics`）、以原租期锚点执行 `confirm_leader`（启动中途取消或失败在未失主时主动 `step_down` 并收敛围栏指标）并托管四个后台循环协调失主/优雅停机 |

## 3. 核心数据流（现有实践）

### 3.1 进程启动与主备接管流

1. [main.rs](../../../kubefoundation/src/main.rs) 先初始化 JSON `tracing_subscriber`，再解析 `--config <toml>`，`Config::load` 解析失败返回 `Error::Config(String)` 保留行列详情，校验失败返回 `Error::Invalid`（含 `fdb.cluster_file` 与 `publish_buffer_bytes >= 1 MiB`）；`ClusterSession::open` 入口亦强制执行 `config.validate()?`。
2. `ClusterSession::open` 启动 FDB 客户端网络与数据库连接，调用 `ClusterDb::open` 幂等初始化 `Base`、`Schema`（当前 `SCHEMA_VERSION = 22`）和 `CompactRevision`。
3. `ClusterSession::campaign` 进入 `campaign_until_leader` 后，通过 `observe_and_watch` 监听 `LeaderEpoch` / `LeaderHeartbeat` FDB watch。观察事务成功后才更新 `Observation`，相同任期和心跳序号复用上次进展时间。发现无主、主动卸任（`LEADER_STATE_VACANT`）、心跳停滞达到本地与当前主节点 `lease_ms` 的较大值或本进程遗留孤儿任期（`owner == self_owner && ACTIVE`）时，立即通过幂等 `ReplaySafe` 的 `try_campaign` 竞选并递增 `epoch`（孤儿任期无需等待 `lease_ms`）。
4. `Backend::open_leader` 在 `self_fence_ms` 剩余预算内仅对 `Mvcc::read_head`（`TxOp::WatchHead`）施加超时读取初始 `(head, compact)`，随后同步创建共享 `Arc<CommitTracker>`、`Mvcc::open_leader`、`Lessor::new`、`Compactor::new` 与 `Watcher::new`，再以原租期锚点执行 `election::confirm_leader` 首次续期确认，并通过 `TaskGroup` 启动 `publisher`、`reaper`、`compactor`、`renewer` 四个后台任务；若启动期间取消或报错退出且围栏尚未失主，`ClusterSession::campaign` 立即调用 `election::step_down` 主动释放主任期并收敛指标。
5. `main.rs` 注册四个 tonic gRPC Service 并监听 `listen.client`；任一后台任务退出或失去 leadership（`Backend::wait`）时调用 `request_shutdown()` 并触发 250ms快速排水停服；收到 `SIGINT`/`SIGTERM` 时先调用 `Backend::start_drain()` 仅关闭客户端 Watch 流（保持 `publisher` 与 `renewer` 存活），在 5s内排空在途 Unary RPC，随后调用 `Backend::shutdown()` 停止后台任务并立即执行 `election::step_down`。

### 3.2 线性一致写路径（`Service` → `Mvcc` / `Lessor` / `Compactor`）

1. `KvService::txn` 直接调用 `mvcc.cas_txn` 并在 FDB 提交完成后立即返回（不等待 Watch 发布进度）；`LeaseService::lease_grant` 直接调用 `lessor.grant`；`KvService::compact` 直接调用 `compactor.compact`。
2. 对带非零租约的 `Put`，`prepare_cas` 将 `LeaseRecord` 非快照读并入 `try_join!`，在 `compare` 匹配确认后校验记录存在且 `revoking == false`，借由 FDB 原生 OCC 与后台 `revoke_lease_step` 互斥防孤儿键。
3. 写事务按业务语义经 `Fdb::write` / `Fdb::write_stamped` / `Fdb::write_stamped_with_hook` 或 `Mvcc::write_events` 执行：
   - **无 KV 事件写**：`put_lease`（`write_stamped` + `AtMostOnce`）、`conflict_barrier_revision(barrier_slots)`（单事务对脏 `WriteBarrier` 槽施加纯写冲突 `write_stamped` + `ReplaySafe`）、`compact` / `reclaim_step`（`Fdb::write`，明确指定 `WritePolicy` 与 `TxBudget`）。
   - **带 KV 事件写**（`cas_txn` 使用 `TxBudget::Op`、`revoke_lease_step` 使用 `TxBudget::batch_op()`，均采用 `WritePolicy::AtMostOnce`）：通过 `Mvcc::write_events` 与 `EventCommitHook`，在 `get_approximate_size().await` 之后、紧贴 `tx.commit()` 前通过 `on_before_commit` 登记带 `barrier_slots` 掩码的二态 `CommitGuard`；凡 `!error.is_maybe_committed()`（明确未提交）均经 `on_not_committed` 立即 `release()`；使用 `PreviousValue` 统一携带旧提交版本和前值，提交成功取回 versionstamp 后原地定型 `Vec<Event>`、将 `kv.key` / `prev_kv.key` / `kv.value` 压紧为独立 `Bytes` 并与 `MvccCache` 零拷贝共享，再 `complete` 至 `CommitTracker`。未知提交、版本戳失败或取消由活动 `CommitGuard::drop` 累加 `dirty_barrier_slots` 并标 `UnknownCommit` 触发屏障恢复。
4. 写操作通过 `MvccTxn::put`（生成 mutation 前受检校验 `chunks`/`raw_len` 上限）/ `delete` / `attach` / `detach` 原子写入 `LatestRecord`、`chunk=0` 内联 `ValueHeader` + payload 分块（`CHUNK_SIZE = 65_024`）、单流有序 `ChangeRecord`（`user_version = event_seq`）、对应 `WriteBarrier` 槽读冲突、`/registry/` 原始字节前缀计数器（至多 4 个斜杠层级）以及 `(3, vs, key)` 绑定索引。

### 3.3 读路径与快路径

1. `KvService::range` 经 `to_query`（复用 `check_read_options` 并强校验正交组合）转换为 `RangeQuery::{Point, List, Page, Count}` 后直接调用 `Mvcc::range`。
2. `Mvcc::range` 在入口及跨窗口循环边界检查本地 `fence.is_lost()` 快拒，并在单点读、计数器读及首个扫描窗口内并发合入零冲突快照读 `Mvcc::fence_read` 校验 FDB `Meta::LeaderEpoch`，按正交请求类型分为四条路径，底层统一由 `scan<S: Sink>`（`Vec<KeyValue>` / `LiveCount`）+ `scan_window` + `RowFeed`（基于 `split_subranges` 与每段有界 `SEGMENT_MAX_BATCHES` 的分片 `buffered` 预取）、显式 `SnapshotSource::{Latest, Historical, Fixed}`、`AuxFuture`/`race_aux` 旁路并发及双层 `MvccCache`（原子 `LivePrefetch` + 三态 `CacheWritePolicy`）驱动：
   - **单键点查快路径（`range_point`）**：`RangeQuery::Point { key, revision }` 单次 `Fdb::read(TxOp::Range, TxBudget::Op)` 通过 `race_prefetch` 并发执行 `fence_read`、`get_read_version`、`tx.get(latest_key)`、按需 `refresh_compact_revision` 与 `LivePrefetch`（`Cached` 持有 `Bytes` 消除 TOCTOU 或 `Speculate` 并行预取），与计数器及范围扫描共用 `read_snapshot` 校验 `FutureRevision`/`Compacted` 并以 `CacheWritePolicy::FillValue` 复用 `row_version` 物化完整单键值，保持 `header_revision = current`。
   - **计数器路径（`range_count`）**：`RangeQuery::Count` 在 `revision == 0` 且命中 `/registry/` 或深度 `<= MAX_COUNTER_DEPTH`（3）的 `/registry/<prefix>/` 时走 `range_fast_count` 单次并发执行 `fence_read + get_read_version + SUB_COUNTER` 点查；未命中或历史计数则走 `scan::<LiveCount>` 纯计数扫描。
   - **全量列表路径（`range_list`）**：`RangeQuery::List`（`limit == 0`）直接走 `scan::<Vec<KeyValue>>(..., limit: None)` 全量扫描到底（`CacheWritePolicy::HintOnly` 命中时复用缓存但绝不向 `ValueCache` 写入冷数据），不触碰 `SUB_COUNTER` 与 分页计数缓存 `page_counts`，返回 `count = kvs.len(), more = false`。
   - **分页列表路径（`range_page`）**：`RangeQuery::Page`（`limit > 0`）在 `revision == 0` 命中 `counter_target` 时由 `open_window` 通过 `race_aux` 并发读取 `read_version + SUB_COUNTER` 与首批 `LatestRecord`（`counter == 0` 或快照校验失败时立即丢弃首批），按 `min(limit, total)` 截断收集；在 `revision > 0` 时先查 分页计数缓存 `page_counts`；命中计数器或分页缓存时按剩余需求限制首批和后续预取，遇墓碑或历史候选时放宽后续批次，按总数与已返回行数判断 `more`。总数未知时先计入缓冲区中可直接判断的记录，遇到需回读的历史版本或缓冲用尽时，以 `SnapshotSource::Fixed(snapshot)` 调 `scan::<LiveCount>` 补算未决尾部，最终统一维护 `more` 与 分页计数缓存 `page_counts`。单次 FDB 读事务均受 `TxBudget::Op` (5s) 硬护栏与固定 2s软窗口续扫保护，组内解析通过 `race_aux` 与下批预取解耦；历史版本由 `read_historical` 经 `SUB_VALUE` 反向读取一行（`limit = 1`）定位首块，墓碑和仅需元数据的查询在此返回；完整读取复用首块，仅续读同一版本中首块声明的剩余分块，并校验实际读取的数据。

### 3.4 Watch 路径

1. `watcher::run_publisher` 内通过 `tokio::select!` 并列运行单一串行 `publish_loop`、常驻 `periodic_progress_loop` 与 `snapshot_loop`：
   - `publish_loop` 从共享 `CommitTracker` 串行执行 `poll_action`：已就绪批经同步无错 `publish_batches` 推入 `PageRing`（越过 `compact` 时先行发布空边界标记页后调用 `advance_head`）；`AdvanceProgress(target)` 发布空水位页推进 `PageRing`；异常恢复在 `recover_dirty` 内按原因分流——`Stall | BufferOffload` 调只读 `current_revision()`、`UnknownCommit` 调写冲突 `conflict_barrier_revision(barrier_slots)` 建立 `target_v`，持跨页 `ChangeCursor` 循环调用 `change_page` 逐页发布并 `advance_head`，最终调用 `finish_recovery`。
   - `periodic_progress_loop` 每 `progress_interval_ms`（`MissedTickBehavior::Skip`）在循环体内检查 `watcher.has_progress_notify_watchers()`，有订阅者时调用带任期围栏的 `mvcc.current_revision()`，统一经 `watcher.request_progress(target)` 驱动发布水位并通过旁路 `periodic_tx: watch::Sender<(u64, i64)>` 发布周期通知目标。
2. `Mvcc::change_page`（`TxOp::WatchRecover`）与 `Mvcc::sync_change_page`（`TxOp::WatchSync`）内部共用单流 `SUB_CHANGE` 扫描、重试安全的跨页游标 `ChangeCursor`（仅保留未水合 `RevisionGroup`，在水合前按 `ChangeRecord` 的 `value_len`/`prev_value_len` 与 `page_bytes` / `WATCH_EVENT_CONCURRENCY` 双约束装箱，消除超额水合与长驻内存放大）及共享 `64 MiB` 互斥授权区间 singleflight `ChangeLogCache`（`change_log` 在事务外协调无交叠区间，`FlightGuard` 按完整 revision 发布已覆盖前缀并唤醒对应等待者，取消或重试时释放剩余区间；读取与水合共用同一 FDB 快照）；采用 `BATCH_OP_TIMEOUT` (10s) 硬护栏与首组豁免的软窗口，`hydrate_event_window` 以 ≤32 事件并发水合并优先复用 `MvccCache::lookup_version_kv`。
3. `WatchService::watch` 监听独立 `drain` 信号，直接将 `Streaming<WatchRequest>` 封装为 `StreamCmd` 入站流传入 `watcher.stream_with(...)`，单流由唯一后台任务 `WatchSession` 驱动并通过基于 `OutQueue` 的取消安全 `WatchStreamReceiver::recv` + `JoinHandle` 终态传播输出；`Background` 统一驱动串行命令状态与 8 槽 `SyncPool`（全局 `sync_sem(32)`，以 `ring_start_rev` 钳位）。每轮依次处理至多一条命令、一页追赶、两页环内回放、一页实时变更，再检查手动与周期进度；连续四轮主动让出。输出反压期间只推进后台任务，不绕过有序输出。

### 3.5 租约与压缩回收流

- **持久到期索引与单步回收合并**：`Mvcc::put_lease` 在同一事务内以两次 `SetVersionstampedKey` 原子写入租约记录与到期索引。`lessor::run_reaper` 先注册 `wake.notified().enable()`，再调用 `Mvcc::find_expired_leases`：
  - 有到期或 `Revoking` 租约时，循环调用 `Mvcc::revoke_lease_step(lease, ...)`。租约记录缺失时直接返回 `RevokeStep::Done`。每个事务先非快照读取最多 32 条绑定，再按事件与事务剩余字节预算续读，累计最多 1000 条。每个窗口最多处理 32 个键，并发读取 `LatestRecord`。仅为仍绑定该租约的存活键物化 `PreviousValue`，依键序生成删除事件。事务为索引清理和租约状态变更预留预算，受事件页 1 MiB 和事务软上限 4 MiB 约束。
  - 只对实际处理的连续绑定前缀执行一次 `clear_range`，结束边界为最后一个已处理的物理绑定键追加零字节。未处理完时在首批事务内置 `revoking = true`，把到期索引迁至 `LEASE_REVOKING_EXPIRY_MS` 并返回 `RevokeStep::Continue`。确认扫描耗尽后，按当前 `revoking` 状态删除对应到期索引和租约记录，返回 `RevokeStep::Done`。普通 CAS 删键和换绑仍逐键解除原绑定。
  - 无到期项时，同一只读事务 `limit = 1` 读取最早未到期时间 `next_expiry_ms`，按 `min(next_expiry_ms - now_ms, scan_interval_ms)` 与 `wake` 信号精确等待。
- **压缩**：`Compactor::compact` 调用 `mvcc.compact` 持久化提升 `CompactRevision` 元数据，`physical = true` 时唤醒 `Compactor.wake` 并等待后台 `reclaimed >= revision`（或停机返回 `Error::LeadershipLost`）；`compactor::run_compactor` 先注册 `notified().enable()` 再通过 `mvcc.compact_revision()`（`TxOp::CompactRevision`）检查水位推进，经 `mvcc.compact_subranges`（基于 `get_range_split_points` 切分单流 `SUB_CHANGE` 压实区间）并发调用 `mvcc.reclaim_step` 清理历史版本、`LatestRecord` 孤儿墓碑及已回收 `ChangeRecord`（每批至多 256 行并受 `FDB_BATCH_TX_BYTES = 4 MiB` 预算按完整行边界截断），由 `RowPacer` 按实际清理行数累加计费（满 256 行消费 1 令牌，单轮耗时越过 `interval_ms / 2` 时下一轮自适应旁路软限速交由 FDB `PriorityBatch` 反压），全部分片完成后更新 `last_reclaimed` 并广播 `reclaimed`。
