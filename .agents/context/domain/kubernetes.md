# Kubernetes v1.35.5 存储层（etcd3 / cacher）领域知识

本文记录 **Kubernetes v1.35.5 `kube-apiserver` 对 etcd v3 存储层的实际调用模式、契约假设与性能特征**，用于界定 KubeFoundation 的 API 子集、正确性红线与优化优先级。底层协议语义见 [etcd.md](./etcd.md)。

## 1. 键空间布局与命名特征

- 所有 Kubernetes 资源对象默认位于统一前缀 **`/registry/`** 下，典型路径形如：
  - 集群级资源：`/registry/<resource>/<name>`（如 `/registry/nodes/node-1`）
  - 命名空间级资源：`/registry/<resource>/<namespace>/<name>`（如 `/registry/pods/default/nginx`）
  - 内部压缩协调键：`/registry/compact_rev_key` 等
- 前缀查询固定以 `/` 结尾，并用前缀上界（末字符 `/` 变为 `0`，即 `[/registry/<prefix>/, /registry/<prefix>0)`）限定目录边界。
- 正常 Kubernetes 对象键均为 ASCII 路径，无空路径段且不以 `/` 结尾。

## 2. KV 读写与分页 LIST 模式

### 2.1 一致性读取

- `kube-apiserver` 经 `etcd/client/v3/kubernetes` 客户端与 `etcd3/store.go` 发起的 `Get`、`List`、`Count` 均采用**线性一致读**（`serializable = false`），不依赖串行滞后读。
- 点查单键使用空 `range_end`；前缀统计使用 `count_only = true`、`revision = 0`。

### 2.2 分页 LIST（Chunking）契约

`apiserver/pkg/storage/etcd3/store.go` 在分页拉取大集合（默认单页 500 条）时的调用序列：

1. **首页**：`Range(key = prefix, range_end = prefix_end, limit = N, revision = 0)`，记录响应中的 `header.revision` 作为整次分页快照版本 `R`。
2. **后续页**：`Range(key = last_key + "\x00", range_end = prefix_end, limit = N, revision = R)`。
3. **终止条件与剩余计数**：
   - 使用 `more` 以及 `len(kvs) < count` 判断是否继续翻页与生成 `continue` token。
   - 当无服务端选择器过滤（`pred.Empty()`）时，使用 `remainingItemCount = count - len(kvs)` 返回给客户端。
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

- `cacher`（`apiserver/pkg/storage/cacher`）启动时先执行全量 `List` 拿到快照版本 `R`，再从 **`start_revision = R + 1`** 建立前缀 Watch（开启 `prev_kv = true`、`progress_notify = true`，并附带 `hasleader = true` metadata）。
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

- Kubernetes 主要将 etcd Lease 用于 **Events** 等带 TTL 的对象（默认 Event TTL 通常为 1 小时）。
- `apiserver/pkg/storage/etcd3/lease_manager.go` 通过 `LeaseManager` 复用租约以减少 `LeaseGrant` 调用：
  - 默认单租约最多复用 **`MaxObjectCount = 1000`** 个对象，并结合 `ReuseDurationSeconds`（默认 60s）窗口复用。
  - **关键特征**：当单个租约到期时，其下可能集中挂载近 **1000 个对象**同时需要回收删除并产生 Watch `DELETE` 事件（在 KubeFoundation 中由 `LeaseRecord` 非快照读与持久化 `revoking` 标记之间的 FDB 原生 OCC 保护并发写，并由 `Lessor` 经 `Mvcc::revoke_page` 按每事务 `revoke_batch` 批量删除与同 revision 推送）。
  - Kubernetes 仅使用 `LeaseGrant`（自动分配 ID），常规路径不依赖 `LeaseKeepAlive` / `LeaseRevoke` / `LeaseTimeToLive` / `LeaseLeases`。

## 5. 压缩（Compaction）行为

- `apiserver/pkg/storage/etcd3/compact.go` 默认每 **5 分钟**执行一次周期压缩，调用 `Compact(ctx, targetRev)` 时**不传 `WithCompactPhysical()`**（即 `physical = false`）。
- 多实例 `kube-apiserver` 通过协调键避免重复压缩，能够容忍合理的 `ErrCompacted` 竞争返回。

## 6. 部署与探针语义

- **`livenessProbe`（如 `/healthz`）**：用于判断进程本身是否卡死（如事件循环/FDB 客户端网络线程僵死）；若将短暂的外部数据库不可达计入 liveness，会引发不必要的 Pod 重启风暴。
- **`readinessProbe`（如 `/readyz`）**：用于判断该实例是否已获得领导权并已**完成 gRPC 端口监听**、可承接 `kube-apiserver` 流量；在端口绑定成功前提前上报 Ready 会导致连接拒绝，在失主或停机排水时应立即翻转为 NotReady。
- **优雅停机与切主**：`kube-apiserver` 依赖 `hasleader` 流及时收到 `Unavailable` 以触发重连到新主；旧主在失去租约或收到停机信号后应有界完成排水与退出，避免后台任务阻塞进程回收。

## 7. 参考来源

1. [Kubernetes v1.35.5 `etcd3/store.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go)
2. [Kubernetes v1.35.5 `etcd3/watcher.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go)
3. [Kubernetes v1.35.5 `cacher/watch_cache.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/cacher/watch_cache.go)
4. [Kubernetes v1.35.5 `etcd3/lease_manager.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/lease_manager.go)
5. [Kubernetes v1.35.5 `etcd3/compact.go`](https://github.com/kubernetes/kubernetes/blob/v1.35.5/staging/src/k8s.io/apiserver/pkg/storage/etcd3/compact.go)
