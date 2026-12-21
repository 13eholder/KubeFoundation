# 协议子集、数据布局与配置基线

## 1. etcd v3.6.5 API 支持矩阵

以 Kubernetes v1.35.5 实际使用的 API 子集为准，由 [service/](../../../kubefoundation-core/src/service.rs) 入口校验并实现：

| gRPC 服务 | 支持的请求形状 | 明确拒绝 / 已知边界 |
| --- | --- | --- |
| `KV.Range` | 线性读（`serializable = false`），正交划分为四类：`Point`（空 `range_end`、`limit <= 1`）、`Count`（非空 `range_end`、`count_only = true`、`limit = 0`；`/registry/` 深度 ≤ 3 且 `revision = 0` 走计数器快路径）、`List`（非空 `range_end`、`limit = 0`）、`Page`（非空 `range_end`、`limit > 0`）；`List`/`Page` 支持 `keys_only` 与按 Key 升序 | `serializable = true`、空 `key`、游标键编码超 `8194B`、负 `limit`/`revision`、`Point` 带 `count_only`/`keys_only`/`limit > 1`、`Count` 带 `keys_only`/`limit != 0`、降序或非 Key 排序、`min/max_{mod,create}_revision` 过滤 |
| `KV.Txn` | 恰好 1 个成功操作（单键 `Put` 或单键 `DeleteRange`）；至多 1 个同键 `EQUAL` 比较（目标 `MOD` 或 `VERSION`，无 `range_end`，空比较表示无条件执行）；至多 1 个失败分支（同键当前全量点查 `Range`，`revision = 0`、`limit <= 1`）；带非零租约 `Put` 经 FDB OCC 校验租约活跃且未回收 | 编码体超 `server.max_request_bytes`（`RequestTooLarge`）、键编码超 `8192B`、多比较/非 `EQUAL`/范围比较、其他比较目标、`Put`/`Delete` 的 `prev_kv`/`ignore_*`/范围删、失败分支非同键当前全量点查 |
| `KV.Put` / `KV.DeleteRange` | 不支持 | 全部拒绝，要求改用 `KV.Txn` |
| `KV.Compact` | `revision > 0`；`physical = false` 提升逻辑压缩水位后立即返回，`physical = true` 唤醒并阻塞等待物理回收水位追平 | `revision <= 0`、`revision <= compact_revision`（`Compacted`）、`revision > current`（`FutureRevision`） |
| `Lease.LeaseGrant` | `id == 0` 自动分配（基于提交 versionstamp 映射）；TTL 钳位至 `[5s, 9_000_000_000s]` | 显式 `id != 0`、`LeaseRevoke`、`LeaseKeepAlive`、`LeaseTimeToLive`、`LeaseLeases` |
| `Watch.Watch` | 创建（`start_revision >= 0`、`prev_kv`、`progress_notify`、单键/前缀/全范围）、取消、手动 `ProgressRequest`（`watch_id = -1` 广播）与周期 `progress_notify`；支持同 revision 多事件按序号有序推送并按完整 revision 分页 | 空 `key`、游标键编码超 `8194B`、负 `start_revision`、非零 `watch_id`、`fragment`、`filters` |
| `Maintenance` | `Status`（经 `LeaderEpoch` 快照围栏校验，返回 `version = "3.6.5"`、估算 `db_size`、`leader`、`raft_term`、`raft_index` 与 `ResponseHeader`） | `Alarm`、`Defragment`、`Hash`、`HashKV`、`Snapshot`、`MoveLeader`、`Downgrade` |

## 2. Revision 映射（[rev.rs](../../../kubefoundation-core/src/rev.rs)）

- FDB 10 字节 `CommitVersion` 由 8 字节大端 `commit_version` 与 2 字节大端批内序号 `batch` 组成。
- 集群首次引导时将 `get_read_version()` 持久化为 `Meta::Base`，之后全局 `revision`（同时用于 KV revision 与 `LeaseGrant` ID）与 `CommitVersion` 按下式无损双向映射：
  - `revision = (commit_version - base) << 16 | batch`
  - `max_revision(rv) = (rv - base) << 16 | 0xFFFF`
- 版本差超出 47-bit 有效空间（预留 `+1` 后继游标余量）或负 revision 转换时直接 fail-fast `assert!`。

## 3. FDB 子空间布局（[layout.rs](../../../kubefoundation-core/src/layout.rs)）

全部键位于 `Subspace::from(cluster_id)` 下，当前 `SCHEMA_VERSION = 22`；用户键 Tuple 编码上限 `MAX_KEY_BYTES = 8192`（范围游标上界允许 `+2`）：

| 子空间 | ID | Key Tuple | Value 与用途 |
| --- | --- | --- | --- |
| `SUB_LATEST` | `1` | `(key,)` | 40B 定长 `LatestRecord`（前 10B `mod_commit` 由 FDB 原子回填 + 30B `ValueHeader`），记录最新存活状态或墓碑 |
| `SUB_VALUE` | `2` | `(key, Versionstamp, -chunk_idx)` | `chunk_idx = 0` 存 30B `ValueHeader` + 首块（至多 `CHUNK_SIZE = 65_024` 字节）；`chunk_idx >= 1` 存后续分块 |
| `SUB_CHANGE` | `3` | `(Versionstamp,)` | 单流全局有序 `ChangeRecord`（`op`、`prev_commit`、`value_len`、`prev_value_len`、`key`），`user_version` 为事务内事件序号（`0..u16::MAX`） |
| `SUB_COUNTER` | `4` | `(suffix: &[u8],)` | `/registry/` 下深度 ≤ 3 前缀的 8B 小端原子计数器（`MutationType::Add`，根键为 `b"/"`），支撑 O(1) 前缀计数 |
| `SUB_META` | `5` | `(name,)` / `("write_barrier", slot)` | `schema`、`base`、`compact_revision`、`leader_epoch`（33B）、`leader_heartbeat`（16B）与 `WRITE_BARRIER_SLOTS = 64` 个冲突屏障槽 |
| `SUB_LEASE` | `6` | `(kind, ...)` | `1`: `(vs,)` → 1B `LeaseRecord { revoking }`；`2`: `(expiry_ms, vs)` → 持久到期索引（回收中迁至 `0` 置顶）；`3`: `(vs, key)` → 绑定键集合 |

## 4. 配置分段（[config.rs](../../../kubefoundation-core/src/config.rs)）

配置文件采用 `#[serde(deny_unknown_fields)]`，`cluster_id`（非零）、`[listen]`（`client` 与可选不同的 `admin`）和 `[fdb].cluster_file` 必填，其余分段提供默认值：

| 分段 | 关键字段与默认值 | 核心约束 |
| --- | --- | --- |
| `[fdb]` | `cluster_file`、`client_threads = 4`、可选 `external_client_library` / `client_tmp_dir` | `client_threads` 为 `1..=1024`，路径非空 |
| `[election]` | `lease_ms = 15_000`、`renew_interval_ms = 3_000`、`self_fence_ms = 12_000` | `renew_interval_ms < self_fence_ms < lease_ms`，且 `lease_ms >= 3 * renew_interval_ms` |
| `[mvcc]` | `scan_batch = 1000`、`scan_concurrency = 128`、`commit_cache_entries = 500_000`、`value_cache_bytes = 1 GiB` | 全部须为正数（两级缓存始终启用） |
| `[compactor]` | `interval_ms = 300_000`、`concurrency = 4`、`max_batches_per_sec = 100` | 全部须为正数 |
| `[watch]` | `progress_interval_ms = 10_000`、`event_queue = 32`、`publish_buffer_bytes = 128 MiB`、`recent_bytes = 512 MiB` | `publish_buffer_bytes >= 1 MiB`，`progress_interval_ms`/`event_queue` 为正 |
| `[server]` | `max_request_bytes = 1.5 MiB` | 范围 `64 KiB..=4 MiB` |

## 5. 状态边界与已知限制

- **进程内状态 vs 持久状态**：集群采用单 Leader Active-Standby 模式。`CommitTracker`、`PageRing`、多级值/版本缓存、分页计数缓存与 `compact_revision` 缓存均为单 Leader 进程内状态；租约状态、到期顺序与 MVCC 数据以 FDB 为唯一事实源。
- **未支持 Watch 分片**：`WatchResponse.fragment` 暂未支持；租约批量回收已按事件页（1 MiB）与事务字节预算（4 MiB）截断保护。
- **历史设计文档**：`.agents/docs/` 位于 [.gitignore](../../../.gitignore) 中不纳入追踪；设计基线以本文件与当前源码为准。
