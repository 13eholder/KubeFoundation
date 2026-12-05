# 设计文档与核心约束基线

> 来源核验状态：基于 `AGENTS.md`、`README.md`、`kubefoundation-proto` 与 `kubefoundation-core` 源码直接提取（核验日期：2026-11-26）；无独立的持久化 ADR 或追踪中的 `.agents/docs/` 设计文档。

## 1. 项目目标与定位（已确立规范）

源自根目录 [AGENTS.md](../../../AGENTS.md)：

- **唯一上层应用**：Kubernetes v1.35.5。
- **协议与行为基准**：对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准。
- **Beta 阶段策略**：允许大规模 fail-fast，不做注入测试、模拟测试、冒烟测试，不追求向后兼容性，允许大规模重构，假设当前没有需要迁移保留的持久化 FDB 数据。

## 2. etcd v3.6.5 API 子集与明确裁减（现有实践 / 契约）

由 [service/kv.rs](../../../kubefoundation-core/src/service/kv.rs)、[service/lease.rs](../../../kubefoundation-core/src/service/lease.rs)、[service/maintenance.rs](../../../kubefoundation-core/src/service/maintenance.rs) 与 [service/watch.rs](../../../kubefoundation-core/src/service/watch.rs) 实现并受单元测试/集成测试覆盖：

| gRPC 服务                   | 支持的请求形状                                                                                                                                                                                                           | 明确拒绝 / 已知边界                                                                                              |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------- |
| `KV.Range`                  | 线性读（`serializable == false`）：正交划分为三类——单键点查 `Point`（`range_end` 为空、`limit <= 1`、拒绝 `count_only`/`keys_only`）、前缀计数 `Count`（`range_end` 非空、`count_only == true`、`limit == 0`、拒绝 `keys_only`；`/registry/<prefix>/` 且 `revision == 0` 走计数器快路径）、范围扫描 `List`（`range_end` 非空、`limit >= 0`、支持 `keys_only` 与升序按 Key 排序） | `serializable = true`、`key` 为空、编码后游标键超 `8194B`、负 `limit`/`revision`、点查带 `count_only`/`keys_only`/`limit > 1`、`count_only` 带 `keys_only`/`limit != 0`、降序/非 Key 排序、`min/max_{mod,create}_revision` 过滤 |
| `KV.Txn`                    | 单比较（`EQUAL`，目标为 `MOD` 或 `VERSION`，单键无 `range_end`）、单成功操作（同键 `Put` 或单键 `DeleteRange`）、至多 1 个失败分支（同键当前全量点查 `Range`，`revision == 0`、`limit <= 1`）；带租约 `Put` 在 `prepare_cas` 中并发读取 `LeaseRecord` 并在 `compare` 匹配后经 FDB OCC 校验租约活跃且 `revoking == false` | 键值载荷超 `server.max_request_bytes`（`RequestTooLarge`）、编码后键超 `8192B`、其余比较个数/操作符/靶标、`Put`/`Delete` 的 `prev_kv`/`ignore_*`/范围删、失败分支非同键当前全量单点查 |
| `KV.Put` / `KV.DeleteRange` | 不支持                                                                                                                                                                                                                   | 全部拒绝，要求改用 `KV.Txn` CAS                                                                                  |
| `KV.Compact`                | `revision > 0`；`physical = false` 更新逻辑压缩水位后立即返回，`physical = true` 唤醒后台 `compactor` 并阻塞等待 `revision` 之前的物理历史记录清理完成；`compactor` 同时按 `compactor.interval_ms`（默认 5 分钟）周期检查逻辑水位推进并回收 | `revision <= 0`、`revision <= compact_revision`（`Compacted`）、`revision > current`（`FutureRevision`）         |
| `Lease.LeaseGrant`          | `id == 0` 自动分配（基于提交 versionstamp 转换），TTL 下限钳位至 `5s`，上限 `9_000_000_000s`                                                                                                                             | 显式指定 `id != 0`、`LeaseRevoke`、`LeaseKeepAlive`、`LeaseTimeToLive`、`LeaseLeases`                            |
| `Watch.Watch`               | 创建（可选 `start_revision >= 0`、`prev_kv`、`progress_notify`、单键/前缀/全范围）、取消、手动 `ProgressRequest`（`watch_id == -1` 广播），以及 10s 周期 `progress_notify`；租约过期批量回收支持同 revision 多事件按 `user_version` 有序推送并按完整 revision 边界分页 | 空 key、编码后游标键超 `8194B`、负 `start_revision`、非零 `watch_id`、`fragment`、`filters`                                              |
| `Maintenance`               | `Status`（经 `LeaderEpoch` 快照读围栏校验后返回 `version = "3.6.5"`、估算库容量 `db_size`、`leader`、`raft_term`、`raft_index` 与 `ResponseHeader`）                                                                                                                                                    | `Alarm`、`Defragment`、`Hash`、`HashKV`、`Snapshot`、`MoveLeader`、`Downgrade`                                   |

## 3. Revision 映射与数据布局设计（现有实践）

### 3.1 Revision 编解码（[rev.rs](../../../kubefoundation-core/src/rev.rs)）

- FDB 10 字节 `CommitVersion` 由 8 字节大端 `commit_version` 与 2 字节大端批内序号 `batch` 组成。
- 集群首次启动时将 FDB `get_read_version()` 持久化为 `Meta::Base`，之后所有 `revision` 与 `CommitVersion` 按以下公式双向映射：
  - `revision = (commit_version - base) << 16 | batch`（`shift()` 以 `checked_sub` 与 `(0..((1i64 << 47) - 1))` release `assert!` 强制 fail-fast 保护，确保所有 `+ 1` 后继游标安全）
  - `max_revision(rv) = (rv - base) << 16 | 0xFFFF`
- 效果：集群首次启动时 `revision` 从低位开始单调增长，且全局无需独立自增发号 key 即可获得严格单调有序的全局 revision（同时用于 KV revision 与 `LeaseGrant` ID）。

### 3.2 FDB 子空间布局（[layout.rs](../../../kubefoundation-core/src/layout.rs) 与 `layout/*.rs`）

全部键位于 `Subspace::from(cluster_id)` 下，当前 `SCHEMA_VERSION = 17`：

| 子空间常量    | ID  | Key Tuple 结构                     | Value / 用途                                                                                                                     |
| ------------- | --- | ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `SUB_LATEST`  | `1` | `(key,)`                           | `LatestRecord`（41B 定长 `bincode`，内嵌 `mod_commit` Versionstamp 占位并由 FDB 原子回填与 `ValueHeader`），记录最新状态与墓碑标记 |
| `SUB_VALUE`   | `2` | `(key, Versionstamp, chunk_idx)`   | `chunk_idx = 0` 存 `ValueHeader`（31B 定长 `bincode`）+ 首块最多 `CHUNK_SIZE = 65_024` 字节切片；`chunk_idx >= 1` 存后续每块最多 `65_024` 字节切片 |
| `SUB_CHANGE`  | `3` | `(Versionstamp,)`                  | 单一全局按提交版本严格定序的 `ChangeRecord`（`op`、`prev_tombstone`、`prev_commit`、`key`），`Versionstamp.user_version` 为事务内递增事件序号（`0..u16::MAX`），支撑同事务多事件有序 Watch 与分片物理压缩 |
| `SUB_COUNTER` | `4` | `(suffix: &[u8],)`                 | 针对 `/registry/` 下全部键（保留首尾 `/` 的原始字节后缀，根键为 `b"/"`，有界深度 `MAX_COUNTER_DEPTH = 4` 属 Schema 契约）使用 FDB `MutationType::Add` 维护计数，支撑根与深度 ≤ 4 前缀 O(1) 单键快照点查 |
| `SUB_META`    | `5` | `(name,)` / `("write_barrier", slot)` | `schema`、`base`、`compact_revision`、`leader_epoch`（33B）、`leader_heartbeat`（16B）以及 `WRITE_BARRIER_SLOTS = 64` 个纯冲突槽位键（正常 KV/租约写仅加读冲突不加写冲突，`UnknownCommit` 恢复仅对脏槽加写冲突） |
| `SUB_LEASE`   | `6` | `(kind, ...)`                      | `1`: `(vs,)` → 租约记录 `LeaseRecord`（17B 定长 `{ ttl_secs, expire_at_ms, revoking }`）；`2`: `(expiry_ms, vs)` → 持久到期索引（Active 存 `expire_at_ms`，Revoking 迁移至 `0` 置顶）；`3`: `(vs, key)` 绑定键集合 |

## 4. 配置分段与关键设计取舍

- **配置分段（[config.rs](../../../kubefoundation-core/src/config.rs)）**：按子系统拆分为 `[fdb]`（`FdbConfig { cluster_file, max_attempts = 6, client_threads = 4, external_client_library, client_tmp_dir }`）、`[mvcc]`（`scan_batch = 1000`、`scan_concurrency = 128`、`scan_window_ms = 2000`、`compact_batch = 256`、`commit_cache_entries = 500_000`、`value_cache_bytes = 1 GiB`）、`[compactor]`（`interval_ms = 300_000`、`concurrency = 4`、`max_batches_per_sec = 100`）、`[lease]`（`revoke_batch = 1000`、`revoke_page_bytes = 1 MiB`、`scan_interval_ms = 60_000`）、`[watch]`（`page_bytes = 1 MiB`、`metrics_interval_ms = 1000`、`progress_interval_ms = 10_000`、`event_queue = 32`、`publish_buffer_bytes = 128 MiB >= page_bytes`、`recent_bytes = 512 MiB`、`publish_stall_ms = 1000`；单层 `event_queue` 队列，共享字节限额 `PageRing`）与 `[server]`（`max_request_bytes = 1.5 MiB` 范围 `64 KiB..=4 MiB`、`loss_drain_timeout_ms = 250`、`graceful_drain_timeout_ms = 5000`）。
- **单进程 Active-Standby 选主（[election.rs](../../../kubefoundation-core/src/election.rs)、[config.rs](../../../kubefoundation-core/src/config.rs)）**：集群同时仅允许一个活跃 Leader 对外提供服务，默认 `lease_ms = 15000`、`renew_interval_ms = 3000`、`self_fence_ms = 12000`；所有写事务与后台清理经非快照读 `Mvcc::fence_leader` 互斥，所有只读入口（`Range`、`Maintenance.Status` 与 Watch 水位/创建快照）均在同一 FDB 读事务中并发执行零冲突快照读 `Mvcc::fence_read` 校验 `Meta::LeaderEpoch`，防止脑裂与旧主越界返回。`CommitTracker`、`Watcher` 广播管道、`MvccCache`、`ChangeLogCache`、`PageCountCache` 与 `Mvcc::compact_rev` 缓存均为单 Leader 进程内状态；Lease 状态与到期排序以 FDB 持久索引为唯一事实源。
- **Watch 共享字节环扇出与读写解耦（[watcher.rs](../../../kubefoundation-core/src/watcher.rs)、[commit.rs](../../../kubefoundation-core/src/commit.rs)）**：写路径 `Mvcc::cas_txn` / `Mvcc::revoke_lease_step` 在事务内对存活前置记录以 `snapshot = true` 内联物化 `prev_kv` 并对触及键的 `WriteBarrier` 槽添加读冲突，于 FDB 提交与写入 `CommitTracker` 后立即返回，不阻塞等待 Watch 发布；`watcher::run_publisher` 由单一串行 `publish_loop`（微批同步推入按字节限额的 `PageRing` 并按 `DirtyReason` 分流只读快照与 64 槽 `WriteBarrier` 写冲突恢复，不打断 `renewer`）、常驻 `periodic_progress_loop`（经单一 `request_progress` 推进发布水位并通过旁路 `periodic_tx: watch::Sender<(u64, i64)>` 广播周期目标，不污染 `ChangePage`）和 `snapshot_loop` 驱动；各 `WatchSession` 在统一工作步数预算下公平处理控制命令、按 `seq` 单步推进的历史环回放（`WatcherMode::Replaying`）、实时环消费与带全局信号量 `sync_sem` 的 8 槽有界 `SyncPool`，追赶路径跨分页持 `ChangeCursor` 并共享 `64 MiB` 互斥授权区间 singleflight `ChangeLogCache` 直读单流 `SUB_CHANGE`，仅在真实压实水位越界时发送带 `compact_revision` 的 `Canceled`。
- **不追踪历史设计文档（已确立规范）**：`.agents/docs/` 保留在 [.gitignore](../../../.gitignore) 中不纳入版本追踪；设计基线以本文件及当前源码实现为准。
- **待确认**：
  - 当前单个 `revoke_batch = 1000` 事务已受 `revoke_page_bytes = 1 MiB` 截断保护，但若单键挂载极大 value 且开启 `prev_kv` 推送 Watch 暂未支持 `WatchResponse.fragment` 分片。
