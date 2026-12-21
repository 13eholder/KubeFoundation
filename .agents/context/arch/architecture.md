# 系统架构与核心数据流

## 1. 系统定位与 Workspace 结构

KubeFoundation 是面向 **Kubernetes v1.35.5** 的 etcd v3.6.5 协议子集实现，以 **FoundationDB（7.3.x）** 作为唯一持久化与线性一致性协调底座。

| Crate | 职责 | 关键依赖 |
| --- | --- | --- |
| [kubefoundation-proto](../../../kubefoundation-proto/Cargo.toml) | 编译并导出 vendored etcd v3.6.5 Protobuf / gRPC 定义（`authpb`、`etcdserverpb`、`mvccpb`） | `prost`、`tonic`、`tonic-prost` |
| [kubefoundation-core](../../../kubefoundation-core/Cargo.toml) | FDB 事务执行、MVCC 存储与布局、Revision 编解码、Active-Standby 选主与围栏、租约回收、物理压缩、提交桥、Watch 扇出、指标定义与 gRPC Service | `kubefoundation-proto`、`foundationdb`、`tokio`、`tonic`、`bincode`、`serde`、`toml`、`bytes`、`futures`、`thiserror`、`tracing`、`metrics`、`async-stream`、`getrandom`、`quick_cache` |
| [kubefoundation](../../../kubefoundation/Cargo.toml) | CLI 与守护进程入口：加载 TOML 配置、初始化 JSON 日志与 Prometheus 导出、托管 Admin HTTP（`/metrics`、`/healthz`、`/readyz`）、驱动选主与 tonic gRPC 服务及优雅停机 | `kubefoundation-proto`、`kubefoundation-core`、`tokio`、`tonic`、`tracing`、`tracing-subscriber`、`metrics-exporter-prometheus`、`http`、`hyper`、`hyper-util`、`http-body-util`、`bytes` |

Workspace 依赖为严格单向 DAG（模块访问规则见 [interfaces.md](../convention/interfaces.md)）：

```text
kubefoundation (bin)
   ├──▶ kubefoundation-core (lib) ──▶ kubefoundation-proto (lib)
   └──▶ kubefoundation-proto (lib)
```

## 2. `kubefoundation-core` 模块职责

所有模块定义于 [kubefoundation-core/src/lib.rs](../../../kubefoundation-core/src/lib.rs)，根模块启用 `#![deny(unreachable_pub)]`：

| 模块 | 职责 |
| --- | --- |
| `config` | 解析并校验 TOML 配置分段（`cluster_id`、`listen`、`fdb`、`election`、`mvcc`、`compactor`、`watch`、`server`） |
| `error` | 领域错误 `Error`、瞬态错误判定与 key 脱敏摘要构造 |
| `util` | 无业务状态跨模块纯工具（半开区间后继、FNV-1a 哈希、时间戳、退避常量与停服等待辅助） |
| `rev` | FDB 10 字节 `CommitVersion` 与 etcd 64 位 `revision` 的无损双向编解码 |
| `layout` | 6 个 FDB 子空间的 Tuple 键编解码、键长校验与定长 `bincode` 记录编解码及结构不变量校验 |
| `command` | 服务层与存储/Watch 层之间的纯内部领域模型（无 proto 类型依赖） |
| `commit` | 写路径与 Watch 发布者之间的共享提交桥：追踪在途提交、有序水位、进度目标与异常恢复标记 |
| `metrics` | Prometheus 指标名常量、低基数标签枚举、元数据注册与打点辅助 |
| `fdb` | 唯一封装 `foundationdb` 网络引导、连接池、事务原语、字节/时间预算、重试驱动与健康采样 |
| `cluster_meta` | 集群 `Base`、`Schema` 与 `CompactRevision` 元数据幂等引导及共享上下文封装 |
| `election` | 基于 FDB 元数据键的单集群 Active-Standby 选主、心跳观察、任期续期、读写围栏与主动卸任 |
| `mvcc` | 纯存储层：线性读写、CAS 事务、多级内存缓存、计数快路径、历史/变更日志分页回读、租约持久化回收与压缩清理 |
| `lessor` | 无内存状态表的租约调度层：租约创建唤醒与后台到期扫描回收循环 |
| `compactor` | 压缩调度层：持久化推进逻辑压缩水位、支撑 `physical = true` 阻塞等待并限速并发驱动物理回收 |
| `watcher` | Watch 发布与扇出层：驱动共享环形缓冲发布、周期/手动进度推进、单流会话调度与存储层历史追赶 |
| `service` | tonic gRPC 协议适配层（`KvService`、`LeaseService`、`MaintenanceService`、`WatchService`）、入参校验与错误映射 |
| `backend` | 装配与生命周期协调层：构建 `ClusterSession` / `Backend` / `AdminProbe`，托管 4 个后台循环并协调失主与停机 |

## 3. 核心数据流

### 3.1 启动、选主与优雅停机

1. [main.rs](../../../kubefoundation/src/main.rs) 初始化 JSON `tracing_subscriber`（输出至 `stderr`）、加载并校验配置、初始化 Prometheus 指标与 Admin HTTP 服务（`/metrics`、`/healthz`、`/readyz`）。
2. `ClusterSession::open` 启动 FDB 网络线程与数据库连接，经 `ClusterDb::open` 幂等初始化或校验 `Base`、`Schema` 与 `CompactRevision`。
3. `ClusterSession::campaign` 监听 FDB 任期与心跳键；当无主、主动卸任、心跳超时或检测到本进程遗留孤儿任期时发起幂等竞选并递增 `epoch`。
4. 赢主后，`Backend` 在自围栏剩余预算内读取当前 `head` 与 `compact` 水位，同步装配共享状态（`CommitTracker`、`Mvcc`、`Lessor`、`Compactor`、`Watcher`），完成首次续期确认并启动 `publisher`、`reaper`、`compactor`、`renewer` 四个后台任务。
5. gRPC 服务绑定成功后再将 `/readyz` 置为就绪。收到 `SIGINT`/`SIGTERM` 时先置 NotReady 并断开 Watch 流（保持 `publisher` 与 `renewer` 存活），最长 5s 排空在途 Unary RPC 后停机并主动卸任；若运行期失主或后台任务异常退出，则快速排水（250ms）并退出进程。

### 3.2 线性一致写路径

1. `KvService::txn`、`LeaseService::lease_grant`、`KvService::compact` 完成协议形状与请求大小校验后直接调用 `Mvcc` / `Lessor` / `Compactor`。
2. 所有写事务在提交前均受 `LeaderFence` 非快照读围栏保护，防止旧主脑裂写入；带非零租约的 `Put` 在同一事务内非快照校验租约存在且未进入回收态，借 FDB OCC 与后台租约回收互斥防孤儿键。
3. KV 写事务原子写入 `LatestRecord`、`Value` 分块（`chunk=0` 内联 `ValueHeader`）、单流有序 `ChangeRecord`、`/registry/` 字节前缀计数器、租约绑定索引，并对触及键对应的 `WriteBarrier` 槽添加读冲突。
4. 带 Watch 事件的写入在提交前登记 `CommitTracker` 在途句柄，提交成功取回 versionstamp 后原地定型事件、回填缓存并通知 `CommitTracker`，随后立即返回客户端（不等待 Watch 扇出）。

### 3.3 线性一致读路径

1. `KvService::range` 将合法请求正交转换为 `RangeQuery::{Point, Count, List, Page}` 交由 `Mvcc::range` 执行。
2. 所有读入口在事务内并发合入零冲突快照读校验 `LeaderEpoch`，并在跨窗口循环边界检查本地失主标记，防止旧主越界返回。
3. 四条读路径策略：
   - **Point**：单次读事务并发预取与点查，命中缓存或读后回填值缓存。
   - **Count**：`revision == 0` 且命中深度 ≤ 3 的 `/registry/` 前缀时直接点查 `SUB_COUNTER`；其余走纯计数扫描。
   - **List**：全量扫描并仅作缓存提示（不向值缓存写入冷数据），避免大列表污染缓存。
   - **Page**：优先结合 `SUB_COUNTER` 或分页计数缓存确定总数与 `more` 契约，按剩余需求有界预取；单次读事务受硬超时与软窗口续扫保护，跨窗口固定逻辑快照版本保证一致性。

### 3.4 Watch 发布与消费路径

1. `watcher` 后台并行运行串行发布循环、周期进度循环与快照采样：
   - 正常路径下，发布循环从 `CommitTracker` 消费有序提交批次并推入按字节限额管理的共享环形缓冲 `PageRing`。
   - 发生积压卸载、停滞或未知提交时，按原因分流恢复：纯积压/停滞用只读快照定界，未知提交仅对脏 `WriteBarrier` 槽施加写冲突屏障定界，再从 `SUB_CHANGE` 逐页回读补齐发布。
   - 周期进度循环在存在 `progress_notify` 订阅者时推进水位并通过旁路通道广播。
2. 每条 gRPC Watch 流由单个会话任务在有界工作轮次内公平处理控制命令、环内历史回放、实时事件推送、进度通知与有界并发的存储追赶（受全局追赶信号量限流）；存储追赶经跨页游标与共享区间 singleflight 缓存直读 `SUB_CHANGE`，仅在真实越过 `compact_revision` 时返回带 `compact_revision` 的取消通知。

### 3.5 租约回收与物理压缩

- **租约回收**：`LeaseGrant` 原子写入租约记录与持久到期索引并唤醒 `reaper`。`reaper` 查询到期索引：有到期或回收中租约时按事件页与事务字节预算循环单步删除绑定键、产生标准 `DELETE` 事件并在耗尽后清理索引与记录；无到期租约时按最早未到期时间与唤醒信号精确睡眠。
- **物理压缩**：`KV.Compact` 持久化推进 `CompactRevision`；`physical = true` 时唤醒并阻塞等待物理回收水位追平。后台 `compactor` 按 `SUB_CHANGE` 分片并发执行物理回收，受事务字节预算与限速器保护，清理过时历史版本、确认未复活的孤儿墓碑与已回收变更日志。
