# 系统架构与核心机制

[English](../en/architecture.md) | 简体中文

本文阐述 KubeFoundation 的系统设计与内部运行机制。全文先建立**架构与基础底座**（第 1–5 节：分层边界、数据布局、选主围栏、多级缓存、事务重试），再展开**核心工作流与后台机制**（第 6–9 节：线性读、单键 CAS 写、Watch 引擎、租约回收与物理压缩）。

- **基础底座**：[1. 顶层权衡与分层架构](#1-顶层权衡与分层架构) · [2. Revision 与键空间](#2-revision-映射与-fdb-键空间布局) · [3. 选主与围栏](#3-active-standby-选主与双路径围栏) · [4. 多级缓存](#4-进程内多级缓存策略) · [5. 事务重试](#5-事务错误处理与重试机制)
- **核心工作流**：[6. 线性一致读](#6-线性一致读路径rangelistpage) · [7. 线性一致写](#7-线性一致写路径单键-cas) · [8. Watch 引擎](#8-watch-引擎) · [9. 租约与压缩](#9-租约回收与物理压缩)

---

## 1. 顶层权衡与分层架构

KubeFoundation 的核心架构决策是将**多副本容灾、线性一致事务与存储水平扩展全部下沉给 FoundationDB**，上层采用**单活 Active-Standby 无状态计算层**而非多活写入：

- **收益**：单 Leader 进程内可直接维护强版本校验的热缓存（免去跨节点缓存失效协议）、无全局锁的低延迟 Watch 内存定序与扇出，并消除多实例间的元数据写冲突。
- **边界与代偿**：单机吞吐受限于单个 Leader 实例资源，且主备切换伴随短暂 Watch 重连；为此系统在 FDB 层提供严格的读写双围栏与秒级优雅卸任，将切换窗口收敛在可控范围内。

![KubeFoundation 系统架构](../assets/system-architecture.svg)

Workspace 由三个严格单向依赖的 crate 组成：`kubefoundation`（守护进程入口）依赖 `kubefoundation-core`（核心存储与服务库）和 `kubefoundation-proto`（vendored etcd v3.6.5 Protobuf / gRPC 定义）。

`kubefoundation-core` 按六层加横切基础模块组织，基础设施依赖严格收口在各自适配层——仅 `fdb` / `layout` / `error` 接触 `foundationdb`，仅 `service` 接触 `tonic` 与 Protobuf：

| 层级 | 模块 | 职责边界 |
| --- | --- | --- |
| **装配层** | `backend` | 协调 `ClusterSession` / `Backend` / `AdminProbe`，托管 4 个后台循环与失主/停机生命周期 |
| **接口层** | `service` | 暴露 `KV` / `Lease` / `Watch` / `Maintenance` gRPC 服务，执行请求形状校验与错误映射 |
| **调度层** | `lessor`、`compactor`、`watcher`、`election` | 分别负责租约到期回收、逻辑与物理压缩、Watch 发布/追赶扇出、Active-Standby 选主与围栏 |
| **存储层** | `mvcc`、`commit`、`cluster_meta` | 线性读写、CAS 事务、多级内存缓存、提交桥与集群元数据幂等引导 |
| **模型层** | `layout`、`command`、`rev` | FDB 6 子空间键/记录编解码、内部纯领域模型、`CommitVersion ↔ Revision` 映射 |
| **事务层** | `fdb` | 唯一持有 FDB 网络线程与连接池，封装事务原语、字节/时间预算、重试策略与健康采样 |
| **横切基础** | `config`、`error`、`util`、`metrics` | TOML 配置解析校验、领域错误与脱敏摘要、无状态工具与 Prometheus 指标注册 |

---

## 2. Revision 映射与 FDB 键空间布局

### 2.1 无损 Revision 映射

KubeFoundation 不依赖额外全局发号器，直接将 FoundationDB 分配的 10 字节全局有序 `CommitVersion`（8 字节大端 `commit_version` + 2 字节大端事务批内序号 `batch`）无损映射为 etcd 64 位 `revision`：

- 集群首次引导时将初始读版本持久化为 `Meta::Base`。
- 后续所有 KV revision 与自动分配的 `Lease` ID 均遵循同一双向公式：
  - 精确提交映射：`revision = (commit_version - base) << 16 | batch`
  - 只读快照上界：`max_revision(read_version) = (read_version - base) << 16 | 0xFFFF`
- 版本差占据 47-bit 有效空间（FDB 提交版本约按每秒 `10^6` 推进，47-bit 约覆盖 4.4 年连续绝对版本空间，并预留 `+1` 后继游标余量），避免 64 位有符号溢出。

### 2.2 FDB 6 子空间布局

全部持久化数据隔离于 `Subspace::from(cluster_id)` 之下（当前 `SCHEMA_VERSION = 22`），用户键 Tuple 编码上限为 `8192 B`（范围游标上界允许 `+2 B`），定长记录采用小端定长 `bincode` 编码：

| 子空间 | ID | Key Tuple 结构 | Value 结构与用途 |
| --- | --- | --- | --- |
| `SUB_LATEST` | `1` | `(key,)` | **40 B 定长 `LatestRecord`**：前 10 B `mod_commit`（提交时经 `SetVersionstampedValue` 原地回填）+ 30 B `ValueHeader`（`chunks`、`raw_len`、`create_rev`、`version`、`lease`）。`version == 0` 表示墓碑。 |
| `SUB_VALUE` | `2` | `(key, Versionstamp, -chunk_idx)` | 按 `CHUNK_SIZE = 65_024 B` 分块存储历史与当前值。`chunk_idx = 0` 内联 30 B `ValueHeader` 与首块数据，`chunk_idx >= 1` 存后续分块。 |
| `SUB_CHANGE` | `3` | `(Versionstamp,)` | 全局单流有序 `ChangeRecord`（`op`、`prev_commit`、`value_len`、`prev_value_len`、`key`），`user_version` 为单事务内事件序号（`0..u16::MAX`），支撑 Watch 追赶、恢复与物理压缩扫描。 |
| `SUB_COUNTER` | `4` | `(suffix: &[u8],)` | 8 B 小端原子计数器（`MutationType::Add`）。仅维护 `/registry/` 根键及深度 ≤ 3 的子目录前缀（单次写至多 4 次原子加减），为 K8s 前缀计数提供 O(1) 快路径。 |
| `SUB_META` | `5` | `(name,)` 或 `("write_barrier", slot)` | 存储 `schema`、`base`、`compact_revision`、`leader_epoch`（33 B）、`leader_heartbeat`（16 B）及 `64` 个写冲突屏障槽（`slot ∈ 0..64`）。 |
| `SUB_LEASE` | `6` | `(kind, ...)` | 租约全部持久状态：`kind = 1` 为 `(vs,)` → 1 B `LeaseRecord { revoking }`；`kind = 2` 为 `(expiry_ms, vs)` → 持久到期索引（进入回收态时迁至 `expiry_ms = 0` 置顶）；`kind = 3` 为 `(vs, key)` → 租约绑定键集合。 |

**关键布局取舍**：

- **`-chunk_idx` 负序号排布**：在 FDB Tuple 字典序中 `-N < ... < -1 < 0`，因此同一版本的 `chunk_idx = 0` 位于该版本范围末尾；历史读反查目标 revision 之前最新版本时，单次反向定位即可直接命中内联 `ValueHeader` 的首块，无需扫描尾部数据块。
- **Versionstamp 原子回填**：`SUB_LATEST`、`SUB_VALUE` 与 `SUB_CHANGE` 均在提交瞬间由 FDB 原子回填统一版本号，避免为发号引入额外串行热点。
- **零内存租约状态表**：租约记录、到期顺序与键绑定全部落盘于 `SUB_LEASE`，Leader 切换后新主无需重建内存租约表即可无缝接管回收。

---

## 3. Active-Standby 选主与双路径围栏

![Active-Standby 选主状态与读写围栏](../assets/election-fencing.svg)

KubeFoundation 采用单 Leader Active-Standby 模式，所有实例仅以 `SUB_META` 中的 `leader_epoch` 与 `leader_heartbeat` 作为全局主备事实源，不依赖进程内状态判断集群身份。

### 3.1 生命周期状态流转

| 阶段 | 核心行为 | 转换条件 |
| --- | --- | --- |
| **1. Standby（观察等待）** | 读取 `leader_epoch` 与 `leader_heartbeat`；若活跃主节点心跳未超 `max(local_lease_ms, record.lease_ms)`，对两键注册 FDB Watch 并挂起等待 | 任一键变更或等待超时立即重查；仅在无主、主动卸任（`VACANT`）、本进程遗留孤儿任期或心跳超时时进入竞选 |
| **2. Campaign（幂等竞选）** | 以可重放 CAS 事务递增 `epoch`，写入 `ACTIVE` 与初始心跳 `seq = 1` | CAS 成功进入启动自确认；发生竞选冲突时随机退避 `5~36 ms` 并返回观察 |
| **3. Confirm（启动自确认）** | 在 `self_fence_ms` 预算内装配状态（读当前水位与压缩水位）并完成首次心跳续期确认 | 首续成功后启动后台任务、绑定 gRPC 并将 `/readyz` 置为就绪；超时则标记失主退出，绝不对外就绪 |
| **4. Active Leader（活跃运行）** | 后台续期任务每 `renew_interval_ms`（默认 `3s`）以非快照读校验 `leader_epoch` 并递增 `heartbeat.seq` | 连续续期失败超过 `self_fence_ms`（默认 `12s < lease_ms 15s`）或检测到 `epoch` 变更时立即触发本地失主隔离，早于备节点接管完成自围栏 |

### 3.2 读写双路径围栏

活跃期的所有数据读写均受 `LeaderFence` 保护，避免旧主脑裂：

- **写路径强围栏**：以**非快照读**校验 `leader_epoch`，将其纳入事务读冲突范围。新主递增 `epoch` 后，旧主任何在途写提交都会被 FDB 冲突中止。
- **读路径零冲突围栏**：以**零冲突快照读**校验 `leader_epoch`，在长扫描跨窗口边界额外复查本地失主标记，兼顾线性一致校验与无写冲突放大。

### 3.3 退出路径

- **优雅卸任（`SIGINT` / `SIGTERM`）**：先将 `/readyz` 置为 NotReady 并主动断开存量 Watch 流，在最长 `5s` 内排空在途 Unary RPC，随后将 `leader_epoch.state` 写为 `VACANT`，促使备节点无需等待完整 `lease_ms` 即可秒级接管。
- **运行期失主**：立即广播失主标记拒绝新请求并置 NotReady，按 `250ms` 预算快速排空后退出进程，交由进程管理器重启重新竞选。

---

## 4. 进程内多级缓存策略

所有缓存均为**单 Leader 进程内非持久加速层**，持久化事实始终以 FoundationDB 为唯一真相：

- **零脏读保证**：任意热读消费值缓存前，均须与当次 FDB 事务读到的 `SUB_LATEST` 精确比对 `mod_commit` 与 `raw_len`；缓存更新按 `CommitVersion` 单调推进，删除或观测到墓碑时按该版本上界立即驱逐旧条目。
- **紧凑拷贝防滞留**：单块值写入缓存前执行紧凑拷贝，避免长期持有 FDB 原始整页缓冲导致内存放大。

### 4.1 四类进程内缓存

| 缓存组件 | 容量与单条限制 | 缓存内容与加速目标 | 淘汰与并发策略 |
| --- | --- | --- | --- |
| `MvccCache::value_cache` | `mvcc.value_cache_bytes`（默认 `1 GiB`，按字节权重淘汰、至多 64 分片）；单值上限 `256 KiB` | `(commit, meta, value)`，加速点查、`CAS` 旧值读取与 Watch `prev_kv` 组装 | 仅由 `Put` 提交、点查与 `CAS else-get` 填充；空值或超大值（`> 256 KiB`）不入缓存并淘汰旧条目 |
| `MvccCache::commit_hints` | `mvcc.commit_cache_entries`（默认 `500_000` 条）；仅缓存 `1 B..=128 KiB` 的键 | 轻量 `(commit, raw_len)` 版本提示，驱动点查与 `CAS` 在读 `SUB_LATEST` 时**并行投机预取 `SUB_VALUE`**，省去一次串行 RTT | `SUB_LATEST` 返回后版本匹配则直接消费预取值，失配即丢弃回读；超大值（`> 128 KiB`）不参与投机预取以免浪费带宽 |
| `page_counts` | 固定 `1024` 条 | `(start, end, revision) → remaining_count`，缓存分页剩余总数 | `Page` 返回 `more = true` 时记录下一页游标对应的剩余条数，消除连续翻页的重复尾计数 |
| `ChangeLogCache` | `64 MiB` / `4096` 段 | Watch 历史追赶的有序 `SUB_CHANGE` 原始日志段 | 内置区间合并 singleflight，多条滞后 Watch 流回读重叠区间时仅发一次 FDB 扫描；`compact_revision` 推进时自动淘汰已压缩段 |

### 4.2 三档缓存写策略（防大扫描污染）

为防止 Kubernetes 启动或重建索引时的全量 `List` 冲刷高频热点值缓存，读路径按场景施加三档写策略：

| 策略 | 适用路径 | 行为 |
| --- | --- | --- |
| **`FillValue`** | `Point` 点查、写提交回填、`CAS else-get` | 同时更新 `commit_hints` 与 `value_cache` |
| **`HintOnly`** | `List`、`Page` 范围扫描 | 允许命中读取 `value_cache`，但未命中回读冷数据时**仅更新 `commit_hints`，不写入 `value_cache`** |
| **`EvictOnly`** | `Count`、`keys_only` 扫描 | 不写入任何新条目，仅在观测到更高版本或墓碑时淘汰过时缓存 |

---

## 5. 事务错误处理与重试机制

所有 FoundationDB 事务均经 `fdb` 层统一重试驱动执行，严格区分**有界预算**、**可重放写**与**至多一次写**。

### 5.1 有界预算与原生错误判定

- **重试与超时**：单次操作最多尝试 `6` 次；FDB 事务超时选项仅在创建事务时设置一次（跨 `on_error()` 重试保留，不重设）。三档墙钟预算：
  - **常规操作预算（`5s`）**：读写、CAS、选主、租约授予、逻辑压缩、水位查询；
  - **批量后台预算（`10s`）**：物理回收、租约批量回收、Watch 变更日志回读；
  - **显式截止时间**：对齐上层绝对截止（续期、主动卸任）。
- **语义透传**：确定性业务错误（`Compacted`、`FutureRevision`、`LeaseNotFound`、`LeadershipLost` 等）原样返回，不被预算超时覆盖；一旦 `commit()` 与所需 `get_versionstamp()` 均成功，立即返回成功。
- **原生 predicate 驱动**：重试判定完全依赖 `FdbError` 原生 predicate（`is_retryable()`、`is_retryable_not_committed()`、`is_maybe_committed()`），不自建错误码白名单。

### 5.2 三类事务执行路径

| 执行路径 | 典型场景 | 读取/准备期错误 | 提交期错误处理 |
| --- | --- | --- | --- |
| **只读事务**（`Fdb::read`） | `Range`、`Status`、水位与日志回读 | `is_retryable()` 调 `tx.on_error(e)` 退避重试，超次/超时返 `Timeout` | 无提交 |
| **可重放写**（`WritePolicy::ReplaySafe`） | 元数据引导、选主/续期/卸任、物理回收、Watch 冲突屏障 | 同上 | 逻辑自身幂等，凡 `is_retryable()` 统一经 `on_error()` 重试 |
| **至多一次写**（`WritePolicy::AtMostOnce`） | 单键 CAS、租约授予/回收、逻辑压缩 | 同上 | 明确未提交（`!is_maybe_committed()`）先经 `CommitHook` 立即释放 `CommitGuard`（不把退避计入在途窗口），其中 `is_retryable_not_committed()` 调 `on_error()` 重试；遇 `is_maybe_committed()`（`commit_unknown_result`）或 `get_versionstamp()` 失败/超时，**严禁重放也不调 `on_error()`**，`CommitGuard` 析构自动标脏屏障槽触发 Watch 恢复，并向上返回 `Timeout`（映射 gRPC `Unavailable`） |

### 5.3 后台退避与存储校验边界

- **后台循环**：选主、续期、租约回收、物理压缩与 Watch 发布循环对瞬态错误（`Error::is_transient()`）按退避重试并随时响应停服信号；非瞬态错误或失主立即上抛终止。
- **校验与脱敏**：底层数据正确性委托给 FDB，仅对实际读取的数据执行解码与结构校验；异常返回 `Error::DataLoss`（不直接 panic），且错误信息仅输出 `fnv1a32(key)` 8 位十六进制摘要，禁止泄露原始 key。

---

## 6. 线性一致读路径（Range/List/Page）

![Range / List 扫描路径](../assets/range-list-path.svg)

### 6.1 入口分流与公共约束

`KV.Range` 仅接受线性读（`serializable = false`），入口依据 `range_end`、`limit`、`count_only` 正交归一化为四条路径；所有路径均在事务内并发合入第 3.2 节的读路径零冲突快照围栏，缓存写策略遵循第 4.2 节定义：

| 路径 | 匹配条件 | 核心目标 | 缓存写策略 |
| --- | --- | --- | --- |
| **Point** | 空 `range_end`、`limit <= 1` | 单键当前值或历史值 | `FillValue` |
| **Count** | 非空 `range_end`、`count_only = true` | 仅返回可见键总数 | `EvictOnly` |
| **List** | 非空 `range_end`、`limit = 0` | 返回完整范围结果 | `HintOnly` |
| **Page** | 非空 `range_end`、`limit > 0` | 返回单页结果与 `more` / `count` 契约 | `HintOnly` |

> `List`、`Page` 与未命中计数器快路径的 `Count` 复用同一套范围扫描引擎。

### 6.2 Point：单次点查与投机预取

1. **并发读取与投机预取**：在单次读事务中并发执行快照围栏、读 `SUB_LATEST`；若 `revision == 0` 且 `commit_hints` 命中可投机条目，同步并行预取 `SUB_VALUE`，命中时省去一次串行 RTT。
2. **版本核验与回读**：热读消费缓存或预取值前必须精确匹配 `SUB_LATEST` 中的 `mod_commit` 与 `raw_len`（失配即丢弃）；未命中时，当前版本按 `mod_commit` 读 `SUB_VALUE`，历史版本反向定位目标 revision 之前最新版本的首块并组装分块。
3. **回填并返回**：按 `FillValue` 更新提示与值缓存；键不存在或为墓碑时返回空结果。

### 6.3 Count：计数器快路径与扫描回退

1. **O(1) 快路径**：当 `revision == 0` 且范围映射到 `/registry/` 根键或深度 ≤ 3 的子目录前缀时，单次点查 `SUB_COUNTER` 直接返回计数。
2. **扫描回退**：普通键范围、更深前缀或历史 revision 回退至固定快照的范围扫描，仅判定可见性并累计数量（不读值），以 `EvictOnly` 顺带淘汰过时缓存。

### 6.4 List / Page：分片扫描与流水线读值

1. **固定快照与首窗预取**：开启读事务时并发确定本次请求唯一的逻辑 `ReadSnapshot` 并预拉首批 `SUB_LATEST`，据此判断数据规模与扫描模式。
2. **自适应分片读取**：小范围直接采用顺序游标；全量 `List` 或大额 `Page` 调用 FDB `get_range_split_points` 按 `512 KiB` 切分子区间，以 `12` 路并发读取 `SUB_LATEST` 并严格按原键序合并。
3. **分组解析与异步预取并行**：每批按 `scan_batch` 将行分类为 `Live` / `Absent` / `Historical`，以 `scan_concurrency`（默认 `128`）并发解析缓存未命中与历史版本；同时异步并行预拉下一批 `SUB_LATEST` 行流，掩盖网络往返延迟。
4. **缓存隔离**：`List` 与 `Page` 使用 `HintOnly`，命中热缓存直返、冷数据不写 `value_cache`，确保大扫描不污染热点缓存。

### 6.5 Page：分页限额、`more` 与尾计数

`Page` 在上述引擎上叠加分页契约，不另建存储路径：

1. **按 `limit` 截断**：至多收集本页所需条目，依据固定快照下是否仍有后续可见键确定 `more`。
2. **总数复用**：`revision == 0` 命中 `SUB_COUNTER` 时直接取持久计数；历史或翻页请求命中进程内 `page_counts` 时直接复用剩余条数。
3. **尾计数与回填**：总数未知时先扫缓冲尾行，必要时在同一固定快照上执行纯计数扫描；当返回 `more = true` 时，将下一页游标与剩余条数写入 `page_counts` 供后续翻页复用（下一页仍需重新通过围栏与快照校验）。

### 6.6 跨事务续扫与异常边界

FoundationDB 单事务存在 5s `transaction_too_old` 上限。扫描触达 `2s` 软窗口时：

1. 主动收口当前读事务，保留逻辑 `ReadSnapshot` 与扫描游标；
2. 开启下一窗口前复查本地失主标记（失主立即中止）；
3. 在新事务中复查 `compact_revision`（目标历史快照已被压缩则返 `Compacted`），沿用原逻辑快照继续扫描。

由此，大 List 与深分页可平滑跨越多个 FDB 物理事务，但始终保持单一逻辑快照一致性。

---

## 7. 线性一致写路径（单键 CAS）

![KV.Txn 单键 CAS 写路径](../assets/cas-write-path.svg)

### 7.1 入口边界与并发非快照读

Kubernetes `etcd3` 将创建、乐观锁更新与删除统一表达为单键 `KV.Txn` CAS。入口校验请求形状、请求大小上限与本地失主标记后，开启 `WritePolicy::AtMostOnce` 读写事务（单键 CAS 伴随 revision、事件与计数器副作用，未知提交绝不可重放）：

1. **四路并发非快照读**：在同一事务内并发执行 `get_read_version()`、写路径强围栏（非快照读 `leader_epoch` 纳入读冲突）、非快照读目标 `SUB_LATEST`，并在比较条件非 `Mod(0)` / `Version(0)` 时尝试缓存投机值预取。
2. **租约 OCC 校验**：带正数租约的 `Put` 同步非快照读 `SUB_LEASE`，确认租约存在且未进入 `revoking`，借 FDB OCC 与后台租约回收互斥，防止写入孤儿绑定键。
3. **Compare 求值**：依据无条件或单键 `EQUAL`（目标为 `MOD` 或 `VERSION`）判断分支。`Compare` 失败或删除不存在键均直接跳过提交；失败分支请求 `else-get` 且键存活时返回当前值并按 `FillValue` 回填缓存。

### 7.2 多子空间原子写入与提交前登记

`Compare` 成功后，在同一 FDB 事务内原子装配全部持久化状态与冲突关系：

- 写入 `SUB_VALUE` 分块与 `SUB_LATEST` 版本头（删除写墓碑）；
- 追加带原子 Versionstamp 的 `SUB_CHANGE` 变更记录；
- 按需维护 `SUB_LEASE` 键绑定与 `SUB_COUNTER`（`/registry/` 前缀原子 `±1`）；
- 对 `fnv1a32(key) % 64` 对应的 `WriteBarrier` 槽添加**读冲突**——相比单键屏障，64 槽分片在正常路径保持零额外写冲突，而在未知提交恢复时只对脏槽施加写冲突范围，将冲突半径压低至 1/64；
- 调用 `commit()` 前通过 `CommitHook` 在 `CommitTracker` 登记 `CommitGuard`（记录最小可能 revision 与 `barrier_slots` 位图），确保低 revision 事件绝不绕过发布水位。

### 7.3 提交后的三种结果处理

| 提交结果 | 处理动作 | 对客户端与 Watch 的影响 |
| --- | --- | --- |
| **提交成功** | 取回 10 B `Versionstamp` 映射为 `revision`，原地定型事件、回填 `MvccCache` 并通知 `CommitTracker` | 客户端立即收到携带新 `revision` 的 `TxnOutcome`，**不阻塞等待 Watch 扇出** |
| **确定未提交** | 先通过 `CommitHook` 立即释放 `CommitGuard`（避免压低 `safe_rev`），再按 `is_retryable_not_committed()` 决定退避重试或报错 | 不污染发布水位，无残留脏状态 |
| **结果未知** | `commit_unknown_result` 或 `get_versionstamp()` 失败/超时：**严禁重放也不调 `on_error()`**，`CommitGuard` 析构自动标脏屏障槽 | 触发 Watch `UnknownCommit` 屏障定界恢复；向客户端返回映射为 `Unavailable` 的 `Timeout` |

---

## 8. Watch 引擎

![Watch 全局定序与异常收敛](../assets/watch-ordering.svg)

Watch 层采用“**无全局写锁的提交桥定序 + 内存环形快路径 + 有序日志追赶与恢复**”，保证每条订阅的 revision 严格单调、同 revision 事件顺序稳定，且已宣告进度水位之下不存在滞留未发事件。

### 8.1 全局定序与实时发布

FDB 分配的 `CommitVersion` 全局单调，但并发提交下高 revision 事务可能先于低 revision 在途事务返回。`CommitTracker` 通过以下闭环消除完成乱序：

1. **登记在途下界**：每个带 Watch 事件的写事务提交前登记 `CommitGuard` 与屏障槽位图，并计算最小可能 revision 下界：
   `min_rev = max(read_revision + 1, local_committed_max + 1, barrier_floor)`。
2. **完成入队**：提交成功时移除自身在途槽位，将定型后的 `CommitBatch` 按 `revision` 插入 `BTreeMap`（若 `revision <= ordered_head` 说明已被恢复路径扫过，直接丢弃）；确定未提交则仅释放槽位。
3. **计算安全水位**：串行发布循环计算全局安全发布水位 `safe_rev = min(slot.min_rev - 1 for slot in inflight)`（无在途写时为 `i64::MAX`）。
4. **按序排空并推环**：仅当待发布队头或进度目标满足 `rev <= safe_rev` 时，按 `revision` 升序批量排空（单页至多 `1 MiB` 且不拆分同一 revision），写入 `PageRing` 并推进 `ordered_head`。
5. **同 revision 与流内定序**：单事务多事件在 `SUB_CHANGE` 中依次附带递增 `user_version`（`0..u16::MAX`），内存与日志回读保持同一顺序；`PageRing` 为每页分配单调递增页序号 `seq`，各 Watch 流独立按 `seq` 消费，写路径无需持有全局 Watch 锁。

### 8.2 Watch 创建、历史追赶与进度通知

1. **单流公平调度**：每条 gRPC Watch 流由独立会话任务在有界工作轮次内公平处理创建、取消、手动 `ProgressRequest`、环内回放、实时推送与存储追赶。
2. **内存回放与存储追赶**：起点位于 `PageRing` 覆盖范围内时直接内存回放；更早起点进入存储追赶——受全局追赶信号量限流，经跨页游标顺序读取 `SUB_CHANGE`，重叠区间由 `ChangeLogCache` 的 singleflight 合并为单次 FDB 扫描，按需回读 `SUB_VALUE` 补齐 `prev_kv`。
3. **衔接与压缩取消**：追赶游标进入 `PageRing` 覆盖范围后按游标无缝切回实时页（不乱序、不重放、不遗漏）；仅当订阅起点真实低于 `compact_revision` 时返回带 `compact_revision` 的取消响应。
4. **进度通知安全约束**：后台周期 `progress_notify`（按 `watch.progress_interval_ms`）与客户端手动 `ProgressRequest` 均经 `CommitTracker` 推进并受 `safe_rev` 约束，确保宣告水位之下绝无未发布事件。

### 8.3 三类异常定序收敛

当正常内存定序受阻时，发布循环按原因分流从 `SUB_CHANGE` 顺序回读补齐发布；恢复结束统一推进 `ordered_head` 与 `barrier_floor = target_v + 1`，并抬升仍挂起的旧在途槽位下界防止重复阻塞：

| 异常类型 | 触发条件 | 定界与恢复机制 |
| --- | --- | --- |
| **队头停滞（`Stall`）** | 某在途写事务阻塞更低待发布目标超过 `1s` | 读取当前 FDB 只读快照水位 `target_v`，逐页回读 `(ordered_head, target_v]` 补齐发布；稍后完成的重复内存批次因 `revision <= ordered_head` 自动丢弃 |
| **缓冲卸载（`BufferOffload`）** | 待发布内存缓冲超过 `watch.publish_buffer_bytes` | 清空可重建的内存待发布缓冲防 OOM，以只读快照定界并从 `SUB_CHANGE` 顺序回读恢复 |
| **未知提交（`UnknownCommit`）** | 写事务遇 `commit_unknown_result` 或 `CommitGuard` 异常 `Drop` | 对脏 `WriteBarrier` 槽提交**写冲突屏障事务**：因写事务对对应槽加了读冲突，屏障提交后所有早于屏障的未知事务要么已落盘且 `revision <= barrier_rev`，要么必然冲突中止；随后回读 `(ordered_head, barrier_rev]` 彻底收敛 |

---

## 9. 租约回收与物理压缩

### 9.1 租约授予、绑定与无状态表回收（`lessor`）

租约记录、到期顺序与键绑定全部持久化于 `SUB_LEASE`，Leader 切换后无需重建内存租约表：

1. **授予与绑定**：`LeaseGrant` 单次提交写入租约记录与 `(expiry_ms, vs)` 到期索引并唤醒后台 `reaper`；带租约 `Put` 在写键的同一事务内通过 OCC 校验租约活跃且未进入 `revoking`，并写入 `(vs, key)` 绑定。
2. **精确休眠**：无到期租约时，`reaper` 按最早未到期时间戳休眠，新租约授予时提前唤醒。
3. **置顶回收与分批删除**：发现已到期或处于 `revoking` 态（`expiry_ms = 0`）的租约后，先将记录标记为 `revoking` 并将到期索引迁至 `expiry_ms = 0` 置顶；随后按 Watch 事件页（`1 MiB`）与事务字节预算（`4 MiB`）分步删除绑定键并产出标准 `DELETE` 事件（每步走正常提交定序），绑定清空后移除租约记录与索引。

### 9.2 逻辑压缩与物理回收（`compactor`）

逻辑可见性边界与物理空间释放分为两个独立阶段：

1. **逻辑压缩即时生效**：`KV.Compact` 在事务中持久化推进 `Meta::CompactRevision`；提交成功后低于该水位的历史读与 Watch 追赶立即返回 `Compacted`，不等待后台清理。
2. **后台分片限速回收**：`compactor` 按 `compactor.interval_ms` 周期运行或受显式压缩唤醒，对目标 `SUB_CHANGE` 区间分片并发回收（受 `concurrency`、事务字节预算与 `max_batches_per_sec` 令牌桶约束），依次清理过时历史 `SUB_VALUE`、确认未复活的孤儿墓碑（若该键在压缩水位后已被重建，`SUB_LATEST` 已指向新存活版本，绝不误删）与已回收的 `SUB_CHANGE` 日志。
3. **同步等待语义**：请求 `physical = true` 时，调用方唤醒后台回收（期间按需旁路限速）并阻塞等待物理回收水位追平；`physical = false` 仅推进逻辑水位即返回。
