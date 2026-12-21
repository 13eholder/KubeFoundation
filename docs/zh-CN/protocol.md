# 协议兼容与边界

[English](../en/protocol.md) | 简体中文

本文说明 KubeFoundation 对 **etcd v3.6.5** gRPC 协议的支持范围、显式拒绝规则、错误映射以及针对 **Kubernetes v1.35.5** `etcd3` 存储层的语义对齐与已知差异。

---

## 1. 裁减原则

KubeFoundation 仅实现 Kubernetes v1.35.5 实际使用的 etcd v3.6.5 API 子集。对于未覆盖的 RPC 或请求字段组合，服务端在协议入口即执行 **fail-fast** 校验并返回明确的 gRPC 错误状态（`Unimplemented` 或 `InvalidArgument`），不会静默忽略不支持的选项。

---

## 2. gRPC API 支持与拒绝矩阵

### 2.1 `etcdserverpb.KV`

| RPC | 支持的请求形状 | 明确拒绝与边界 |
| --- | --- | --- |
| `Range` | 仅线性读（`serializable = false`），正交划分为四类：<br>• **Point**：空 `range_end`，`limit <= 1`<br>• **Count**：非空 `range_end`，`count_only = true`，`limit = 0`（`/registry/` 深度 ≤ 3 且 `revision = 0` 走 O(1) 计数快路径）<br>• **List**：非空 `range_end`，`limit = 0`，支持 `keys_only`<br>• **Page**：非空 `range_end`，`limit > 0`，支持 `keys_only`<br>排序仅允许 `SortTarget::Key` 且 `SortOrder::None` 或 `SortOrder::Ascend` | • `serializable = true`、空 `key`、负 `limit` / 负 `revision`<br>• 游标键 Tuple 编码超过 `8194 B`<br>• `Point` 携带 `count_only` / `keys_only` / `limit > 1`<br>• `Count` 携带 `keys_only` / `limit != 0`<br>• 降序、非 Key 排序目标、以及 `min/max_{mod,create}_revision` 过滤 |
| `Txn` | 单键原子 CAS：<br>• `success`：恰好 1 个操作，须为单键 `Put` 或单键 `DeleteRange`<br>• `compare`：0 个（无条件执行）或 1 个同键 `EQUAL` 比较，目标为 `MOD` 或 `VERSION`（无 `range_end`）<br>• `failure`：0 个或 1 个同键当前全量点查 `Range`（`revision = 0`、`limit <= 1`、`SortOrder::None`、无 `keys_only`/`count_only`）<br>• 带正数 `lease` 的 `Put` 在事务内强一致校验租约存在且未进入回收态 | • 编码请求体超 `server.max_request_bytes`（`RequestTooLarge`）<br>• 键 Tuple 编码超 `8192 B`<br>• `success.len() != 1`、`compare.len() > 1`、`failure.len() > 1`<br>• 非 `EQUAL` / 范围比较 / 其他比较目标 / 跨键比较<br>• `Put` 携带 `prev_kv` / `ignore_value` / `ignore_lease`<br>• `DeleteRange` 携带非空 `range_end` 或 `prev_kv`<br>• 失败分支非同键当前全量点查 |
| `Put` | 不支持 | 全部返回 `Unimplemented`，要求改用 `KV.Txn` |
| `DeleteRange` | 不支持 | 全部返回 `Unimplemented`，要求改用 `KV.Txn` |
| `Compact` | `revision > 0`；`physical = false` 推进逻辑压缩水位即返，`physical = true` 唤醒并阻塞等待物理回收水位追平 | • `revision <= 0`（`InvalidArgument`）<br>• `revision <= compact_revision`（`OutOfRange: compacted`）<br>• `revision > current_revision`（`OutOfRange: future revision`） |

### 2.2 `etcdserverpb.Lease`

| RPC | 支持的请求形状 | 明确拒绝与边界 |
| --- | --- | --- |
| `LeaseGrant` | 仅支持 `id == 0` 自动分配（基于提交 versionstamp 映射）；`ttl < 5` 自动钳位至 `5s`，`ttl <= 9_000_000_000s` | • 显式 `id != 0`（`Unimplemented`）<br>• `ttl > 9_000_000_000s` 或毫秒时间戳溢出（`OutOfRange`） |
| `LeaseRevoke`、`LeaseKeepAlive`、`LeaseTimeToLive`、`LeaseLeases` | 不支持 | 全部返回 `Unimplemented` |

### 2.3 `etcdserverpb.Watch`

| 请求类型 | 支持的请求形状 | 明确拒绝与边界 |
| --- | --- | --- |
| `CreateRequest` | 单键、前缀或全范围（`key` 非空）；`start_revision >= 0`；支持 `prev_kv` 与 `progress_notify`；同 revision 多事件按序号有序并按完整 revision 分页 | • 空 `key`、游标键编码超 `8194 B`、负 `start_revision`（`InvalidArgument`）<br>• 显式 `watch_id != 0`、`fragment = true`、非空 `filters`（`Unimplemented`） |
| `CancelRequest` | 按 `watch_id` 取消流内指定订阅并回报 `canceled = true` | 忽略未知 `watch_id` |
| `ProgressRequest` | 推动安全水位确认后向流内订阅广播进度通知（全部活跃订阅水位一致时合并为 `watch_id = -1`） | 空 `RequestUnion` 返回 `InvalidArgument` 并终止流 |

### 2.4 `etcdserverpb.Maintenance` 及其他服务

| 服务 / RPC | 支持状态 | 说明 |
| --- | --- | --- |
| `Maintenance.Status` | 支持 | 经 `LeaderEpoch` 快照围栏校验，返回 `version = "3.6.5"`、估算 `db_size`、`leader`、`raft_term`、`raft_index` 与 `ResponseHeader` |
| `Maintenance` 其余 RPC | 不支持 | `Alarm`、`Defragment`、`Hash`、`HashKV`、`Snapshot`、`MoveLeader`、`Downgrade` 全部返回 `Unimplemented` |
| `Auth`、`Cluster` 等服务 | 未注册 | 不在 tonic gRPC 服务集合中注册 |

---

## 3. 错误码与文案映射

所有对外错误统一对标 etcd v3.6.5 错误文案，使 Kubernetes `etcd3` 存储层与 `client/v3` 的错误分类（重试、冲突重建、重新 List-Watch 等）保持原生行为：

| 场景 / 内部错误 | gRPC `Code` | 对外错误文案 |
| --- | --- | --- |
| 请求历史 revision 已被压缩 | `OutOfRange` | `etcdserver: mvcc: required revision has been compacted` |
| 请求 revision 超过当前头版本 | `OutOfRange` | `etcdserver: mvcc: required revision is a future revision` |
| 租约 TTL 超过上限 | `OutOfRange` | `etcdserver: too large lease TTL` |
| 绑定不存在或正在回收的租约 | `NotFound` | `etcdserver: requested lease not found` |
| 请求编码长度超 `server.max_request_bytes` | `InvalidArgument` | `etcdserver: request is too large` |
| 参数非法（空键、负值、键超长、`serializable`） | `InvalidArgument` | `etcdserver: invalid request: <reason>` |
| 未支持的 RPC 或字段组合 | `Unimplemented` | `etcdserver: unsupported request: <reason>` |
| FDB 写冲突耗尽（`NOT_COMMITTED`） | `Aborted` | `etcdserver: transaction conflicted` |
| 事务超时、FDB 瞬态错误或失主 | `Unavailable` | `etcdserver: request timed out` / `etcdserver: leader changed` / `etcdserver: fdb error <code>` |
| 停服排水期间新建或存量 Watch 流 | `Unavailable` | `etcdserver: no leader` |
| 实际读取的数据解码失败或缺失分块 | `DataLoss` | `etcdserver: data loss or corruption detected: <ctx>: key digest <fnv1a32>`（仅输出 8 位哈希摘要，不泄露原始 key） |
| 其他内部异常 | `Internal` | `etcdserver: internal error: <detail>` |

---

## 4. 与 Kubernetes v1.35.5 `etcd3` 的语义对齐

KubeFoundation 针对 Kubernetes `apiserver` 存储层的高频调用模式做了精确对齐：

- **Create / Update / Delete 统一走 `KV.Txn`**：完整支持 `Create`（`Compare::Mod(0)` + `Put`）、`GuaranteedUpdate`（`Compare::Mod(rev)` + `Put` + 失败分支 `else-get`）与 `Delete`（`Compare::Mod(rev)` + 单键 `DeleteRange` + 失败分支 `else-get`）。
- **List 与分页（`Continue` Token）**：`RangeResponse.more` 与 `count` 严格遵循同一逻辑快照，配合 `/registry/` 深度 ≤ 3 前缀原子计数器与分页尾计数缓存，支撑大规模集群的资源分页与 `Count` 查询。
- **`cacher` Bookmark 与进度推进**：支持 `progress_notify` 周期水位推进与客户端主动 `RequestProgress`，保证宣告水位之下绝无迟到事件；当流内全部非未来订阅者处于同一水位时合并返回 `watch_id = -1` 广播帧。
- **Compacted 重同步信号**：当 Watch 起点或滞后追赶真实越过 `compact_revision` 时，返回带 `canceled = true` 与 `compact_revision` 的 `WatchResponse`，触发 `apiserver` / `cacher` 自动执行重新 List-Watch。
- **Events 租约复用**：支持 `LeaseGrant(id = 0)` 按 TTL 批量绑定事件对象，并在到期后由后台 `lessor` 原子清理绑定键并产出标准 `DELETE` Watch 事件。

---

## 5. 与原生 etcd v3.6.5 的已知差异

| 维度 | 原生 etcd v3.6.5 | KubeFoundation |
| --- | --- | --- |
| **共识与拓扑** | 多节点 Raft 集群，支持 `MemberList` / `MoveLeader` | 单活 Active-Standby 无状态计算层 + FoundationDB 7.3 持久化集群 |
| **`Status` 与 `ResponseHeader`** | 返回 Raft 集群成员 ID、Raft Term 与 Raft Index | `version` 固定返回 `"3.6.5"`；`raft_term` 对应选主 `epoch`；`raft_index` 对应当前 `revision`；`db_size` 为 FDB 集群子空间的估算逻辑字节数 |
| **Watch 分片** | 支持 `WatchCreateRequest.fragment` 拆包超大事件页 | 暂不支持 `fragment`（携带时返回 `Unimplemented`）；事件按完整 revision 分页推送 |
| **读写限制** | 默认 `max-request-bytes = 1.5 MiB`，允许 `serializable` 读 | 默认 `server.max_request_bytes = 1.5 MiB`（可配范围 `64 KiB..=4 MiB`）；全部读强制线性一致，拒绝 `serializable = true` |
| **持久化与备份** | 本地 BoltDB + `Maintenance.Snapshot` / `Defragment` | 由 FoundationDB 承担多副本、快照备份与存储空间整理，不暴露 etcd 层快照与碎片整理 RPC |
