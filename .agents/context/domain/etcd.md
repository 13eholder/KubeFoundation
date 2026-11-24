# etcd v3.6.5 协议与客户端领域知识

本文记录 **etcd v3.6.5 gRPC 协议语义与官方 Go 客户端（`go.etcd.io/etcd/client/v3`）关键行为**，作为 KubeFoundation 实现协议子集与排查边界问题的语义基准。Kubernetes v1.35.5 在此协议之上的具体调用模式见 [kubernetes.md](./kubernetes.md)。

## 1. MVCC Revision、Key 区间与排序语义

1. **全局单调 Revision**：
   - `revision` 为有符号 64 位整数（`int64`），必须为正整数（`> 0`）；请求中 `revision == 0` 表示当前最新状态，`revision < 0` 为非法参数。
   - 每次修改（Put / Delete / 事务写）推进全局 revision；每个键记录 `create_revision`、`mod_revision`、`version`（存活期内从 1 递增，删除后重建重置为 1）与 `lease`。
   - 删除事件的 `mvccpb.Event` 中，`kv.mod_revision` 为删除提交版本，`kv.create_revision = 0`、`kv.version = 0`、`kv.lease = 0`、`kv.value` 为空；若开启 `prev_kv`，`prev_kv` 携带被删前的完整版本。
2. **半开区间编码**：
   - `range_end` 为空：单键点查 `[key, key + \x00)`。
   - `range_end == "\x00"`：无上界范围扫描；当 `key == "\x00"` 时表示全键空间。
   - 常规前缀查询（`WithPrefix`）：将前缀末字节加 1 作为 `range_end`（如 `/registry/pods/` → `/registry/pods0`），区间为 `[key, range_end)`。
   - 分页续扫（`WithFromKey` / continue key）：上页最后一条键追加 `\x00` 作为下一页 `key`。
3. **响应头（`ResponseHeader`）**：
   - `cluster_id`、`member_id`、`revision`（响应生成时的存储全局 revision）、`raft_term`（主任期 / epoch）。

## 2. KV（Range / Txn / Compact）协议语义

### 2.1 `KV.Range`

- **线性读与串行读**：默认 `serializable = false` 为线性一致读；`serializable = true` 允许从本地滞后副本读。
- **分页与 `count` / `more` 契约**：
  - `limit > 0` 限制本次返回的 `kvs` 数量，但 `count` 始终表示**忽略 `limit` 后该区间在目标 `revision` 下匹配的存活键总数**。
  - `more` 表示区间内仍有未返回的键（即 `count > len(kvs)` 且非 `count_only`）。
  - 指定历史 `revision > 0` 时，若 `revision < compact_revision` 返回 `OutOfRange`（`ErrCompacted`）；若 `revision > current` 返回 `OutOfRange`（`ErrFutureRev`）。
- **`count_only` 与 `keys_only`**：`count_only = true` 不返回 `kvs`（`more = false`），仅返回 `count`；`keys_only = true` 返回键和元数据但清空 `value`。

### 2.2 `KV.Txn`

- 单事务原子求值 `compare` 列表：全部成立执行 `success`，否则执行 `failure`。
- `CompareTarget::MOD` 对不存在键的当前值为 `0`；`CompareTarget::VERSION` 对不存在键的当前值为 `0`。
- `TxnResponse.succeeded` 指示分支走向，`responses` 按序对应所执行分支的操作结果；所有操作共享同一个 `header.revision`（若发生写入则为提交 revision）。

### 2.3 `KV.Compact`

- **逻辑压缩与物理压缩**：
  - `physical = false`（默认）：持久化提升 `compact_revision` 水位后即返回，历史版本由后台异步回收。
  - `physical = true`：etcd v3.6.5 服务端会阻塞等待该 revision 之前的历史数据完成物理回收后再返回应答。
- **错误边界**：`revision <= compact_revision` 返回 `ErrCompacted`（`OutOfRange`）；`revision > current` 返回 `ErrFutureRev`（`OutOfRange`）。

### 2.4 请求大小上限

- etcd 默认单请求上限 `--max-request-bytes` 为 **1.5 MiB**，gRPC 侧同时存在单条入站消息上限（tonic 默认 4 MiB，超限在解码阶段返回 `OutOfRange`）。
- 应用层拒绝超大请求对应的领域错误消息为 `etcdserver: request is too large`（`InvalidArgument`）。

## 3. Watch 双向流协议与 `client/v3` 关键行为

### 3.1 消息类型与顺序不变量

单条 gRPC 双向流可复用多个 `watch_id`（从 0 起单调分配）。响应分类及必须满足的顺序不变量：

| 响应类型 | 字段特征 | 必须满足的顺序与协议约束 |
|---|---|---|
| 创建确认 | `created = true`, `watch_id = id` | 必须早于该 `watch_id` 的一切 `Event` / `Progress` / `Canceled` |
| 事件推送 | `len(events) > 0`, `watch_id = id` | 按 `mod_revision` 单调递增；同一键无重复、无遗漏；流内事件与控制应答不得因单队列互相阻塞死锁 |
| 取消通知 | `canceled = true`, `watch_id = id` | **必须是该 `watch_id` 的最后一条消息**；此后不得再发出该 `watch_id` 的任何事件或进度 |
| 压缩/驱逐取消 | `canceled = true`, `compact_revision > 0` | 客户端视为不可自动续订的 `ErrCompacted`，要求上层重新 LIST |
| 进度通知 | `len(events) == 0 && !created && !canceled && compact_revision == 0 && header.revision != 0` | **因果序**：`Progress(R)` 之前必须已将该通知覆盖范围内所有 `mod_revision <= R` 的事件入队发送 |

### 3.2 `ProgressNotify` 与 `WatchProgressRequest`

- **周期进度通知**：创建 Watch 时设置 `progress_notify = true`，服务端在空闲期周期性为该 `watch_id` 发送 `WatchResponse{watch_id: id, header: {revision: R}}`。
- **主动进度请求**：客户端发送 `WatchProgressRequest` 后，服务端在追平请求时刻的存储 revision `R` 后返回进度通知；广播响应使用 `watch_id = -1`。
- **`client/v3` 续订水位更新规则**：
  - `client/v3`（`client/v3/watch.go`）用 `IsProgressNotify()` 识别进度响应（对具体 `watch_id` 和 `watch_id == -1` 均生效；`watch_id == -1` 会广播到该流上所有子流）。
  - 客户端收到 `Event` 或 `ProgressNotify` 后推进该子流的已确认水位，断线重连时从 **`lastRev + 1`** 重新创建 Watch。
  - **两类致命乱序后果**：
    1. 若 `Progress(R)` 早于某个 `mod_revision <= R` 的事件到达且随后断线，客户端会从 `R + 1` 续订，**永久丢失该事件**。
    2. 若对未来起点 `start_revision = S` 的 Watch 发出 `Progress(R)` 且 `R < S - 1`（即 `R + 1 < S`），客户端将水位覆盖为 `R`，重连时从 `R + 1 < S` 开始，破坏原始起始版本契约。

### 3.3 `CompactRevision` 与 `ErrCompacted`

- 在 `client/v3` 中，只要 `WatchResponse.Canceled == true && WatchResponse.CompactRevision != 0`，客户端即向调用方返回 `ErrCompacted` 且不再尝试原位续订。
- 若服务端因内存缓存驱逐而取消落后 Watch 时填充非零 `compact_revision`，即使持久化历史尚未压缩，客户端也会按 `ErrCompacted` 处理并触发全量 relist。

### 3.4 `hasleader` 元数据与无主拒绝

- 客户端可在 gRPC metadata 中携带 `hasleader: true`（`clientv3.WithRequireLeader`）。
- 失去领导权或无主时，服务端需断开/拒绝带该标记的流并返回 `Unavailable`（错误文本含 `etcdserver: no leader`），促使客户端快速重连切换至新主。

## 4. Lease 与 Maintenance 协议语义

1. **`Lease.LeaseGrant`**：
   - `ID == 0` 时由服务端自动分配正整数租约 ID（全局唯一）。
   - TTL 过小通常钳位至最小存活时间（如 5s），超过上限（`9_000_000_000` 秒）返回 `ErrLeaseTTLTooLarge`（`OutOfRange`）。
   - 绑定不存在或已过期租约的 `Put` 返回 `ErrLeaseNotFound`（`NotFound`）。
   - 租约到期后，服务端删除其关联的所有键并生成标准 `DELETE` Watch 事件（含 `prev_kv`）；批量回收同事务删除的多个键共享同一 `mod_revision`（`WatchResponse` 内按事件序推送）。
2. **`Maintenance.Status`**：
   - 返回服务端版本（`version = "3.6.5"`）、存储占用估计（`dbSize`）、`leader`、`raftTerm`、`raftIndex` 以及 `header.revision`。

## 5. 事务执行保障、客户端重试与未知状态边界

### 5.1 服务端不保证跨网络边界的“无未知提交”

1. **Raft 应用 vs RPC 返回边界**：
   - etcd 内部通过 Raft 保证**已进入 Raft 日志的提议在状态机上至多应用一次**；但服务端**不维护通用请求去重回执**，也不承诺向客户端返回提交终态。
   - 当写请求（`KV.Txn` / `Lease.LeaseGrant` / `KV.Compact`）在提交途中遇到服务端超时（`etcdserver: request timed out` → `Unavailable`）、Leader 切换（`etcdserver: leader changed` → `Unavailable`）、TCP 断连或客户端超时/取消（`DeadlineExceeded` / `Canceled`）时，**调用方处于“未知是否已提交”状态**——该写入可能已进入 Raft 并落地生效，也可能已失败或被丢弃。
2. **允许以未知失败响应收尾**：
   - 在与 etcd v3.6.5 对标时，存储服务端遇到无法确定是否已提交的底层事务异常时，**直接向调用方返回 `Unavailable` / 请求超时错误符合协议语义**；只要**不在未查证已提交与否的前提下于服务端内部盲目重放非幂等写事务**，就不会破坏线性一致性与 CAS 语义。

### 5.2 官方 `client/v3` 客户端重试策略（`retry_interceptor.go` / `retry.go`）

`go.etcd.io/etcd/client/v3` 的一元调用重试拦截器区分只读与变更两类 RPC：

| 策略分类 | 覆盖操作 | 重试条件与硬红线 |
|---|---|---|
| **`repeatable`**（幂等只读） | `Range`（`Get` / `List` / `Count`） | 仅在非本地 Context 错误（非 `Canceled`/`DeadlineExceeded`）且属于瞬态 `Unavailable`（排除 `ErrCompacted`、`ErrRequestTooLarge` 等不可恢复错误）时自动重试 |
| **`nonRepeatable`**（write-at-most-once） | `Put`、`DeleteRange`、**`Txn`** | **严格限制重放**：仅在初始连接尚未建立、请求确定未发出（如无可用端点/连接未就绪）的 `Unavailable` 下允许重试；一旦请求已通过活跃连接发往服务端后返回 `Unavailable`、`request timed out` 或发生本地 Context 超时/取消，**客户端绝不自动重放**，直接把未知错误交给上层处理 |

## 6. 标准错误文本与 gRPC 状态码映射

`client/v3` 与 Kubernetes `etcd3` 存储层同时依赖 gRPC `Code` 与 `etcdserver:` 错误字符串（`rpctypes`）识别语义：

| 错误场景 | 典型错误文本 | gRPC Status Code |
|---|---|---|
| 历史版本已压缩 | `etcdserver: mvcc: required revision has been compacted` | `OutOfRange` |
| 请求未来版本 | `etcdserver: mvcc: required revision is a future revision` | `OutOfRange` |
| 租约 TTL 过大 | `etcdserver: too large lease TTL` | `OutOfRange` |
| 租约不存在 | `etcdserver: requested lease not found` | `NotFound` |
| 请求体过大 | `etcdserver: request is too large` | `InvalidArgument` |
| 请求超时 | `etcdserver: request timed out` | `Unavailable` |
| 无主 / 切主 | `etcdserver: no leader` / `etcdserver: leader changed` | `Unavailable` |
| 事务冲突 | `etcdserver: transaction conflicted` | `Aborted` |
| 不支持的选项/操作 | `etcdserver: unsupported request: ...` | `Unimplemented` |

## 7. 参考来源

1. [etcd v3.6.5 `rpc.proto`](https://github.com/etcd-io/etcd/blob/v3.6.5/api/etcdserverpb/rpc.proto)
2. [etcd v3.6.5 `client/v3/watch.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/watch.go)
3. [etcd v3.6.5 `client/v3/retry_interceptor.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/retry_interceptor.go)
4. [etcd v3.6.5 `client/v3/retry.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/retry.go)
5. [etcd v3.6.5 `client/v3/kubernetes/client.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/client/v3/kubernetes/client.go)
6. [etcd v3.6.5 `server/etcdserver/v3_server.go`](https://github.com/etcd-io/etcd/blob/v3.6.5/server/etcdserver/v3_server.go)
