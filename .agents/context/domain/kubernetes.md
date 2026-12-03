# Kubernetes v1.35.5 存储层（etcd3 / cacher）领域知识

本文记录 **Kubernetes v1.35.5 `kube-apiserver` 对 etcd v3 存储层的实际调用模式、契约假设与性能特征**，用于界定 KubeFoundation 的 API 子集、正确性红线与优化优先级。底层协议语义见 [etcd.md](./etcd.md)。

## 1. 键空间布局与命名特征

- 所有 Kubernetes 业务资源对象默认位于统一前缀 **`/registry/`** 下，典型路径形如：
  - 集群级资源：`/registry/<resource>/<name>`（如 `/registry/nodes/node-1`、`/registry/minions/<name>`）
  - 命名空间级资源：`/registry/<resource>/<namespace>/<name>`（如 `/registry/pods/default/nginx`）
  - 内部状态与协调键：`/registry/masterleases/<ip>`、`/registry/peerserverleases/<id>`、`/registry/ranges/servicenodeports` 等内部键，以及**不带 `/registry/` 前缀的根级压缩协调键 `compact_rev_key`** 和恒不存在的存活探针键 **`/registry/health`**（`/healthz/etcd` 约 1.3/s 探测，必须走完整线性读并返回空 `kvs`）。
- 范围扫描仅发生在“单种资源全量”或“单资源单命名空间”内部，不存在跨资源扫描（`kube-apiserver` 按 `GroupResource` 通过 `--etcd-servers-overrides` 构建独立存储与客户端连接，天然无跨资源事务或跨资源版本比较）；单命名空间扫描强制补齐尾部 `/`，即 `[/registry/<prefix>/, /registry/<prefix>0)`（`/` 为 `0x2f`、`'0'` 为 `0x30`），全资源无 `/` 区间为 `[/registry/pods, /registry/podt)`。
- **Revision 单调性与非连续契约**：K8s 将 `mod_revision` 映射为 `metadata.resourceVersion`，仅要求同一后端域内为正 `int64` 且严格单调递增，**不要求连续 `+1`**（可直接由 FDB Versionstamp 映射）。
- **字段消费边界**：
  - `ResponseHeader`：仅读取 `revision`（`cluster_id`、`member_id`、`raft_term` 未消费）。
  - `KeyValue`：业务对象仅读取 `key`、`value`、`mod_revision`；`version` 仅用于 `compact_rev_key` 的 CAS；`create_revision` 与读侧 `lease` 未读取。
  - `StatusResponse`：仅读取 `version`（`feature_support_checker.go` 校验是否启用 `RequestWatchProgress`）、`db_size`（每 30s `--etcd-db-metric-poll-interval`）与 `errors`。
- **负载分布与热点写放大特征**（基于 KWOK Density 2,000 节点 / 40,000 Pod 实测）：
  - 核心压力源于**少数控制面热点键百倍至千倍原地 CAS 覆写 + 16~32KB 大对象全量序列化追加 + 多路前缀 Watch**：Pods 呈双峰分布（69% 为 2~4KB 状态更新、31% 为 16~32KB 完整对象，写放大约 10.9×）；Deployment / ReplicaSet 均值 ~22.8KB（写放大 ~170×）；单个系统 DaemonSet 写放大可达 ~2400×；`/registry/leases/*`（约 466B，写放大 ~534×）；Events 约 680B、一次性写入（1.0×）并挂载 3660s 租约。

## 2. KV 读写与分页 LIST 模式

### 2.1 一致性读取

- `kube-apiserver` 经 `etcd/client/v3/kubernetes` 客户端与 `etcd3/store.go` 发起的 `Get`、`List`、`Count` 均采用**线性一致读**（`serializable = false`），不依赖串行滞后读。
- 点查单键使用空 `range_end`：独立 `Get`（含 `/registry/health`）固定传 `limit = 1`、`Txn.Else` 回读传 `limit = 0`（或 `1`），不携带 `count_only` / `keys_only`；前缀统计使用 `count_only = true`、`revision = 0`、`limit = 0`（配合 `--etcd-count-metric-poll-period` 默认 1m 轮询）；`getKeys` 在 `SizeBasedListCostEstimate` 下使用 `keys_only = true`。

### 2.2 分页 LIST（Chunking）契约

`apiserver/pkg/storage/etcd3/store.go` 在分页拉取大集合（默认单页 500 条）时的调用序列：

1. **首页**：`Range(key = prefix, range_end = prefix_end, limit = N, revision = 0)`，记录响应中的 `header.revision` 作为整次分页快照版本 `R`。
2. **后续页**：`Range(key = last_key + "\x00", range_end = prefix_end, limit = N, revision = R)`。
3. **终止条件、剩余计数与自适应 limit**：
   - 使用 `len(kvs) < count`（而非依赖 `more`）判断是否继续翻页与生成 `continue` token。
   - 当无服务端选择器过滤（`pred.Empty()`）时，使用 `remainingItemCount = count - len(kvs)` 返回给客户端；当过滤命中率较低时，`store.go` 会在循环中自适应倍增 `limit`（默认 500 起倍增至上限 10,000）。
   - **约束**：服务端不得在达到 `limit` 后直接把 `count` 截断为 `limit + 1`，否则会破坏 `remainingItemCount` 与继续判定契约；但若每页重复全扫剩余范围计算 `count`，总扫描量为 $O(N^2 / \text{page\_size})$。
4. **排序与过滤**：始终按 Key 升序（默认顺序），不使用降序、非 Key 排序或 `min/max_{mod,create}_revision` 过滤。

### 2.3 写入与删除（纯 CAS Txn）

Kubernetes 不直接调用裸 `KV.Put` / `KV.DeleteRange`，全部变更均通过 `KV.Txn` 表达：

| 操作 | `compare` 条件 | `success` 分支 | `failure` 分支 |
|---|---|---|---|
| Create（新建） | `MOD(key) == 0` | `Put(key, val, lease)` | 无（或点查确认冲突） |
| GuaranteedUpdate（更新） | `MOD(key) == expected` | `Put(key, val, lease)` | `Range(key)`（单键线性点查最新值用于重试） |
| Delete（删除） | `MOD(key) == expected`（或 `VERSION`） | `DeleteRange(key)`（单键） | `Range(key)` |

- 不使用 `prev_kv` / `ignore_value` / `ignore_lease`、范围删除或多键事务。

## 3. Watch、Bookmark 与 WatchCache 一致性

### 3.1 List-Watch 交接

- `cacher`（`apiserver/pkg/storage/cacher`）启动时先执行全量 `List` 拿到快照版本 `R`，再从 **`start_revision = R + 1`** 建立前缀 Watch（固定开启 `prev_kv = true`、`progress_notify = true`，并附带 `hasleader = true` metadata）；不使用 `filters`、`fragment` 与 `send_initial_events`；此外各 `apiserver` 副本也会单独 Watch 根级单键 `compact_rev_key`。
- `cacher` 为底层 Reflector 配置 `MaxInternalErrorRetryDuration = 30s` 容错窗口：收到 `Unavailable`（含 `etcdserver: no leader`）时在 30 秒内仅从上次 `lastRev + 1` 原地重建流而不清空内存缓存，超时后才退化为全量 relist；收到 `ErrCompacted` 时普通 Watch 触发全量 relist，分页 LIST 经 `handleCompactedErrorForPaging` 返回带 `ResourceVersion = -1` 的 410 continue token。
- 期间若有并发写入，Watch 需从历史日志追平 `R + 1 .. head` 后无缝衔接实时流，保证无丢事件、无乱序、无重复。

### 3.2 `ProgressNotify` → Bookmark → 缓存水位

- `etcd3/watcher.go` 将收到的每个 `IsProgressNotify()` 响应转换为 Kubernetes 内部 **Bookmark** 事件，传递给 `watch_cache.go`。
- `watch_cache.go` 收到 Bookmark（或事件）后推进缓存的 `resourceVersion` 水位，并**立即唤醒正在等待该 `resourceVersion` 的一致读 / Watch 请求**。
- **正确性红线**：
  - 若服务端发送了 `Progress(R)`，而某些 `mod_revision <= R` 的变更事件尚未送达客户端，WatchCache 会提前把水位推到 `R`，导致等待 `R` 的读请求观测到**缺失该变更的过期状态**（破坏线性一致性/因果读）；同时断线重连会跳过这些事件。
- `kube-apiserver` 的 `RequestProgress` 机制在一致性读回源缓存、空前缀水位推进等路径下会主动发送 `WatchProgressRequest`，要求服务端严格保证因果顺序。

### 3.3 `ErrCompacted` 与 Relist 风暴

- 一旦底层 Watch 收到带非零 `compact_revision` 的 `Canceled`，`cacher` 判定历史已不可续订，触发全量重新 `List`（Relist）重建缓存。
- 在高写入或慢消费者场景下，若服务端因本地缓存驱逐频繁返回伪 `compact_revision`，会放大为反复 Relist，加重存储读取压力。

## 4. Lease 复用与事件对象 TTL

- Kubernetes 将 etcd Lease 主要用于三类不同生命周期机制的区分：
  - **`/registry/events/*`**：挂载 etcd 原生租约（默认 1 小时 TTL + 60s 复用余量即 `3660s`），写入后不再续期，依赖存储端到期批量清理；
  - **`/registry/masterleases/*` 与 `/registry/peerserverleases/*`**：挂载短租约（默认 `15s`，`5% * 15s = 0` 不触发复用），每 `10s` 申请新租约并覆写换绑实现续期；
  - **`/registry/leases/*`（`coordination.k8s.io/v1`）**：完全不使用 etcd 租约（`lease = 0`），是普通 KV 对象，由客户端经 CAS Txn 周期更新 `spec.renewTime`。
- `apiserver/pkg/storage/etcd3/lease_manager.go` 通过 `LeaseManager` 复用租约以减少 `LeaseGrant` 调用：
  - 默认单租约最多复用 **`MaxObjectCount = 1000`** 个对象，并结合 `ReuseDurationSeconds`（默认 60s）窗口复用。
  - **关键特征**：当单个租约到期时，其下可能集中挂载近 **1000 个对象**同时需要回收删除并产生 Watch `DELETE` 事件（在 KubeFoundation 中由 `LeaseRecord` 非快照读与持久化 `revoking` 标记之间的 FDB 原生 OCC 保护并发写，并由 `Lessor` 经 `Mvcc::revoke_page` 按每事务 `revoke_batch` 批量删除与同 revision 推送）。
  - Kubernetes 仅使用 `LeaseGrant`（自动分配 ID），常规路径不依赖 `LeaseKeepAlive` / `LeaseRevoke` / `LeaseTimeToLive` / `LeaseLeases`。

## 5. 压缩（Compaction）行为

- `apiserver/pkg/storage/etcd3/compact.go` 默认每 **5 分钟**执行一次周期压缩，使用根级键 `compact_rev_key` 经 `Version == expectVersion` 互斥协调，且每次传入 `Compact(ctx, targetRev)` 的是**上一周期（5 分钟前）记录的版本号**（滞后一个周期为慢 Watch 预留追赶窗口），调用时**不传 `WithCompactPhysical()`**（`physical` 恒为 `false`）。
- 多实例 `kube-apiserver` 通过协调键避免重复压缩，能够容忍合理的 `ErrCompacted` 竞争返回。

## 6. 存储层错误容忍度与未知状态契约

Kubernetes 控制面（`kube-apiserver` + 控制器）建立在**乐观并发控制 + 水平触发（level-triggered）调谐重试**之上；结合 [etcd.md §5](./etcd.md#5-事务执行保障客户端重试与未知状态边界)，存储层对各类 RPC 的错误容忍边界与绝对红线如下：

| 操作路径 | K8s / `apiserver` 如何处理未知或瞬态错误 | **可容忍**的服务端返回 | **绝不可容忍**的语义破坏（红线） |
|---|---|---|---|
| **`KV.Range`**<br>(`Get` / `List` / `Count`) | `client/v3` 按 `repeatable` 在瞬态 `Unavailable` 上透明重试；若仍超限/超时，`apiserver` 返回 `504`/`500` 给上层重发 List | 瞬态 `Unavailable`、`DeadlineExceeded`/`Timeout`、越过压缩水位的 `OutOfRange(ErrCompacted)` | 返回不一致快照、静默缺 key、截断 `count` 破坏 `remainingItemCount` / `more` 契约 |
| **`KV.Txn` (`Create`)**<br>(`MOD == 0`) | 收到 `Unavailable`/`Timeout` 后向调用方返回 `5xx`；哪怕写操作其实已落盘，上层重试会命中 `MOD != 0` 并转化为标准 `409 AlreadyExists` | 提交结果未知时**直接返回 `Unavailable` / `Timeout`**（不做服务端重放） | 服务端在未知是否已落盘的情况下盲目重放 `Txn`，导致把已成功提交错判为 `succeeded = false` 或状态错乱 |
| **`KV.Txn` (`GuaranteedUpdate` / `Delete`)**<br>(`MOD == expected`) | 收到 `Unavailable`/`Timeout` 后返回 `5xx` 或由 `GuaranteedUpdate`/控制器重新 `Get` 最新对象再推进；若 CAS 明确不成立（`succeeded = false`）则触发标准 `409 Conflict` 重试 | 同上：**未知状态直接报错返回 `Unavailable` / `Timeout`** | 服务端盲目重放造成并发交错下错误返回 `Conflict`、破坏 `compare` 与 `failure` 分支点查一致性，或允许绑定失效租约产生孤儿键 |
| **`Lease.LeaseGrant`** | `LeaseManager` 遇到 `Unavailable`/`Timeout` 仅使当次申请失败，后续可重新申请新租约；偶发已落盘但未回执的空租约无对象绑定，TTL 到期后自然清理 | `Unavailable`、`Timeout`（仅影响瞬时申请，极低频空租约可自愈） | 重复/冲突分配相同 Lease ID，或持久化结构损坏导致静默丢失绑定键值回收 |
| **`KV.Compact`** | 多 `apiserver` 实例并发发起压缩，本身允许并发竞争返回 `ErrCompacted`；单次超时或 `Unavailable` 会由下一轮 5 分钟周期或其余实例补齐 | `ErrCompacted`、`Unavailable`、`Timeout` | 破坏单调水位（回退 `compact_revision`）或在物理删除后返回错误的历史视图 |
| **`Watch.Watch`** | `cacher` 收到 `Unavailable`（含 `no leader`）或断流后，按已确认 `lastRev + 1` 自动重连；仅当收到非零 `compact_revision` 才触发全量 Relist | `Unavailable`（断流重连）、失去领导权断开（`hasleader`） | 事件乱序/丢事件、并发提交的迟到写入未按因果序补齐、`Progress(R)` 超前于未送达事件，或伪造 `compact_revision > 0` 引发大规模 Relist 风暴 |

### 对架构简化的指导原则

1. **区分“协议正确性红线”与“体验增强型兜底”**：
   - 凡是**只要不盲目重放、直接返回 `Unavailable`/`Timeout` 就完全合法**的外部请求路径（如 `KV.Txn`、`Lease.LeaseGrant`），存储层不必为了隐藏极罕见的 `commit_unknown_result` 而强制背负高复杂度或热路径写放大；
   - 反之，**不能交给客户端自己重试收敛的路径**必须守住内部自闭环（例如活跃 Leader 选主抢占、`Watch` 并发提交因果序与迟到提交扫平兜底、防止带租约写产生孤儿键）。
2. **禁止在服务端对 `maybe_committed` 盲目重试**：只要某类非幂等写选择了“去掉服务端查证收据”，遇到 `maybe_committed` 或无法确认是否已提交的错误时，唯一合法的动作是**立刻放弃重试并返回 `Error::Timeout`（`Status::unavailable`）**。

## 7. 部署与探针语义

- **`livenessProbe`（如 `/healthz`）**：用于判断进程本身是否卡死（如事件循环/FDB 客户端网络线程僵死）；若将短暂的外部数据库不可达计入 liveness，会引发不必要的 Pod 重启风暴。
- **`readinessProbe`（如 `/readyz`）**：用于判断该实例是否已获得领导权并已**完成 gRPC 端口监听**、可承接 `kube-apiserver` 流量；在端口绑定成功前提前上报 Ready 会导致连接拒绝，在失主或停机排水时应立即翻转为 NotReady。
- **优雅停机与切主**：`kube-apiserver` 依赖 `hasleader` 流及时收到 `Unavailable` 以触发重连到新主；旧主在失去租约或收到停机信号后应有界完成排水与退出，避免后台任务阻塞进程回收。

## 8. 参考来源

1. [Kubernetes v1.35.5 `etcd3/store.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go)
2. [Kubernetes v1.35.5 `etcd3/watcher.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go)
3. [Kubernetes v1.35.5 `cacher/watch_cache.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/cacher/watch_cache.go)
4. [Kubernetes v1.35.5 `etcd3/lease_manager.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/lease_manager.go)
5. [Kubernetes v1.35.5 `etcd3/compact.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go)
