# FoundationDB 领域知识

## 1. 适用范围与版本

本文用于本项目的 FDB 事务、存储布局、提交恢复、租约回收和 Rust 异步代码开发。区分 **FDB 原生保证**、**binding 行为**和**项目约束**，不能把应用协议当成数据库自动提供的能力。

- Rust binding：`foundationdb 0.11.0`，以 [Cargo.lock](../../../Cargo.lock) 为准。
- API：开启 `fdb-7_3` 与 `embedded-fdb-include`，见 [Cargo.toml](../../../Cargo.toml)。嵌入头文件不等于嵌入数据库或动态客户端库。
- 原生语义以文末固定到 FDB 7.3.79 的官方源码文档和 options 定义为依据。官网滚动文档可能展示更新版本，不能据此直接启用新功能。
- 当前应用是单节点：一个 Backend、一个 Store、一个 lessor。FDB 自身的分布式事务能力不意味着本应用已经实现多节点调度或接管协议。

## 2. 数据模型与事务视图

FDB 是按 **key 的原始字节字典序**排列的 KV 数据库。key 和 value 都是字节串；数据库不理解 Kubernetes 对象、租约、revision 或 bincode 结构。

事务使用 MVCC 读视图和乐观冲突检测：

1. 第一次读取时获取 read version，也可显式调用 `get_read_version()`。
2. 同一事务中的数据库读取基于该版本；默认 read-your-writes 使事务看到自己的先前写入。
3. 普通读取建立 read conflict ranges，写入建立 write conflict ranges。
4. 提交时检查冲突；成功后该事务的写入原子生效。新读取在默认因果保证下可观察到此前已确认的提交。

**新建 Transaction 不等于已经固定了 read version。** 不要在创建事务后执行很久的外部工作，再假设其读视图来自事务对象创建时。

只读事务一般无需 commit；这不意味着可将多个独立只读事务拼成一个数据库快照。应用层跨事务的一致视图必须另有协议。[来源 1、2、4]

## 3. 普通读取、snapshot 与冲突范围

| 操作 | 冲突语义 | 本项目用途 |
|---|---|---|
| `get/get_range(..., false)` | 普通 tracked read，建立对应读冲突范围 | CAS 比较、lease 状态、附件归属、回收完成条件、提交证据扫描 |
| `get/get_range(..., true)` | snapshot read，不自动建立对应读冲突范围 | 无写入依赖的读取、候选扫描；修改前须重新验证条件 |
| `set/clear` | 写入通常建立写冲突范围，不自动等价于先读取旧值 | 与已有 tracked read 组成条件更新 |
| `atomic_op(Add, ...)` | 在提交时原子变换，通常相当于只写不读 | 对象计数与业务写入同事务更新 |
| `add_conflict_range` | 只增加冲突范围，不读写实际数据 | 提交恢复屏障 |

Snapshot 不是“读不到一致快照”，而是**不让这次读取自动约束后续提交**。若使用 snapshot 判断“对象仍属于旧 lease”后删除，其他事务可在中间改变归属，导致误删。

冲突具有提交顺序：在后提交的事务，其 read conflict range 与自 read version 之后已提交事务的 write conflict range 相交时会冲突。两个盲写同一 key 不等于自动执行 CAS；不能只靠 write-write 重叠保证比较条件。

附加 read conflict range 应在相关写入之前完成。read-your-writes 层可能不为本事务已经写过的 key 再添加所期望的读冲突；不要把“先写后补读冲突”当成通用修复。

候选扫描可以 snapshot，实际修改事务必须 tracked read 并重新判断。Range 的 `limit`、key selector 和返回范围会影响读冲突边界，不应假定一次限量扫描保护了整个命名空间。[来源 1、2、4、7]

## 4. 提交错误与重试

### 4.1 使用原生 predicate，不手写错误码分类

| 结果或 predicate | 含义 | 项目处理原则 |
|---|---|---|
| commit 成功 | 写入已提交 | 返回原结果；若获取提交标识失败，恢复原标识，不能重做业务 |
| `is_retryable_not_committed()` | 明确未提交，且允许重试 | 调用原生 on_error，重建事务内读取和业务判断 |
| `is_maybe_committed()` | 可能已提交 | 进入提交恢复，查证原请求结果；不能直接重放 |
| `is_retryable()` | FDB 认为错误可重试 | 不是“业务事务肯定没执行”的证明 |
| 不满足上述可恢复分支 | 不能依此自行推断回滚或成功 | 返回相应错误或按内部不变量 fail-fast，不盲目重放 |

`FdbError` 的三个 predicate 调用原生 `fdb_error_predicate`。错误码可用于诊断、明确的协议映射和测试断言，但不应再构建一套重复的提交分类表。[来源 3、5]

### 4.2 on_error 不是提交结果查询

- `Transaction::on_error(error)` / `TransactionCommitError::on_error()` 处理原生退避与事务重置，返回可继续使用的 Transaction。
- on_error 成功不证明原提交没有发生；它可能接受提交结果未知的错误。
- on_error 后不需要再 reset，也不要无条件销毁重建事务而丢弃其退避状态。
- 重试时必须重新读取业务条件。不要继续使用前一轮的 L、lease 状态、附件或计数快照。
- `reset()` 重置客户端事务状态，不会撤销已经提交的写入。
- 事务重试不会回滚内存修改、网络发送、文件写入等外部副作用。请求 ID 在逻辑请求开始时生成，不能在未知提交恢复期间更换。

项目使用原生事务管理请求内恢复；不为方便重试重新引入通用事务执行框架。[来源 1、2、4]

### 4.3 三种不同的时间边界

- **FDB 原生 MVCC 历史窗口**：不能依靠一个老 read version 无限读写；长事务可能遇到 `transaction_too_old`。通常应按约 5 秒的事务窗口设计，而不是把它当作精确可用时长承诺。
- **TransactionTimeout / database transaction_timeout**：客户端可配置的事务取消期限，不等于 MVCC 窗口。
- **RPC deadline、Tokio 取消、进程关闭**：调用方或应用停止等待，不等于已提交事务回滚。

**项目不主动设置 FDB transaction timeout。** 也不能绕到数据库级默认选项偷偷加入它。API 610 及以上的 on_error 不会像早期 API 一样重置 timeout/retry limit 等持久选项，不能复制旧版本的逐轮设置逻辑。

commit 发出后取消 future/transaction，提交可能已经发生，甚至可能随后发生。禁止把取消或超时统一翻译成“未写入”。[来源 1、2、3、7]

## 5. 提交不确定性必须通过协议收敛

FDB 的提交结果未知是客户端可观察到的真实情况。目标不是假装数据库永远不产生这种情况，而是**在服务端恢复原业务结果，避免重复执行或把专门的 Unknown 业务状态推给调用方**。

当前 `PendingCommit<T>` 保存原 read version、原结果及 `Unknown/Committed` 状态：

- CAS 的 `req_id` 同时写入 L 和 VHeader；L 被覆盖后可查 V。
- Grant 的 `req_id` 写入 LeaseRecord；从原 read version 之后的 lease 记录查回原提交版本，再还原原 LeaseID。
- 已知提交成功但 versionstamp future 失败，也查回原提交标识，不重新创建对象或租约。
- 已知 Committed 却找不到按协议必须存在的证据，属于内部不变量失败，不能改判成未提交。
- Compact 使用单调水位恢复：水位已达到目标说明效果已满足；仍保留原请求结果，而不是伪装成一次新调用。

`PendingCommit` 是请求内状态，不是全局 pending 队列或跨 RPC 去重表。客户端重新发起 RPC、进程丢失请求上下文、响应在网络上丢失，不自动具备跨请求 exactly-once；永久不可达时也不能保证成功响应。

### 5.1 为什么“查不到记录”仍不能重试

设原事务为 O，恢复事务为 R。R 查不到证据时，O 可能仍在提交途中。要允许重新执行，必须同时覆盖两种竞态：

| 提交顺序 | 必须具备的保护 |
|---|---|
| O 在 R 的读视图之前已提交 | 证据仍存在，R 能查到原结果 |
| O 在 R 读取之后、R 提交之前提交 | R 对证据所在范围的 tracked read 与 O 的写冲突，R 不能据旧的“未命中”宣布失败 |
| R 先提交屏障，O 随后尝试提交 | R 的 write conflict 与 O 的 read conflict 相交，阻止 O 之后落地 |

因此，恢复屏障不仅需要写冲突范围，也需要能发现“原提交抢先完成”的读冲突范围。只写一个任意 fence key 并不充分。

本项目的对应关系：

- **CAS**：原事务读取 L；恢复 tracked read L，必要时扫描保留 V；未命中时对 L key 添加 write conflict 并提交屏障。
- **Grant**：原事务在 `(6, 4, req_id)` 对应范围添加 read conflict；恢复 tracked 扫描 lease 证据；未命中时对同一请求的范围添加 write conflict 并提交屏障。
- Grant fence key 只用于冲突检测，不写持久 value，不是新增请求结果表。不同请求使用不同范围，避免正常 Grant 互相串行化。
- 屏障提交失败或结果不确定时继续恢复循环，不能当作屏障已经成功。

这是建立在 FDB 原生冲突规则上的**项目恢复协议**，不是调用一次 on_error 就能自动获得的行为。实现见 [CAS 恢复](../../../kubefoundation-core/src/store/txn.rs)、[Grant 恢复](../../../kubefoundation-core/src/store/lease.rs)、[Compact 恢复](../../../kubefoundation-core/src/store/compact.rs)。

### 5.2 恢复证据不能先被回收

**屏障只能阻止旧事务今后提交，不能证明它过去从未提交。** 如果证据已删除，“未命中 + 屏障成功”可能把已经执行的请求错误重放。

- 当前 Grant 到期后清理业务 key、附件和 Expiry，但保留 `expiring=true` 的 LeaseRecord 和原 req_id。它不可再附着，却仍是提交证据。
- 当前 CAS 依赖保留的 L/V；逻辑 Compact 不等于已具备安全的物理 GC。
- 恢复已过期的 Grant 要返回原 LeaseID，而不是新建替代租约；随后 Put 可能因租约已过期而被拒绝，这是确定结果，不是提交未知。
- 启用 GC 前必须证明恢复窗口、证据保留和跨页历史读取都安全。不能只按 TTL、compact 水位或“本机现在没有 pending”删除证据。

保留证据有空间成本；当前 lease 墓碑尚不回收。分页能限制单次响应大小，不能自动保证恢复扫描在一个 MVCC 窗口内完成。

## 6. Versionstamp、read version 与应用 revision

| 表示 | 含义 |
|---|---|
| FDB read version | 事务读取的数据库版本，不含该事务尚未产生的提交顺序字段 |
| 原生 versionstamp：10 字节 | 前 8 字节为大端 commit version，后 2 字节为同 commit version 内的事务序号 |
| Tuple Versionstamp：12 字节内容 | 原生 10 字节加 2 字节 user version；还需考虑 Tuple 的类型编码 |
| 应用 revision | 本项目的映射值，不是原生 FDB 时间戳或墙钟时间 |

同一事务中的 versionstamped mutations 得到相同的原生 10 字节提交版本。user version 是应用提供的事件区分字段，不是 FDB 自动递增的事件序号。

当前映射为：

```text
revision = ((commit_version - base) << 16) | batch
read_upper(rv) = ((rv - base) << 16) | 0xFFFF
```

`read_upper` 是可见上界，不要求数据库中真的存在一笔写入使用该 revision。不得改变 base 后继续解释旧数据，也不得把 revision 当成 TTL 毫秒。

`SetVersionstampedKey/Value` 的 mutation 参数最后附带 **4 字节小端偏移**。提交时 FDB 移除该尾部，并在偏移处替换 **10 字节**；偏移尾部不是持久化数据，不能把它的长度算进实际 record 长度。

Rust 中先取得 `get_versionstamp()` future，再 commit，提交后才等待该 future。提前等待会等不到提交结果；只读或被优化成只读的事务不保证有 versionstamp。提交前不能依靠普通读取去读取刚设置的 versionstamped 内容，相关范围可能返回 `accessed_unreadable`。

当前 C key 为 `(bucket, versionstamp)` 且 user version 固定为 0：同一事务内写多个同桶事件会覆盖同一个 key。因此当前回收事务每次只删除一个业务 key；不能仅把循环放进一个事务就实现安全批量删除。[来源 2、3、4；代码：[rev.rs](../../../kubefoundation-core/src/rev.rs)、[layout.rs](../../../kubefoundation-core/src/layout.rs)]

## 7. Key 与 value 必须分开编码

| 使用位置 | 编码规则 | 不能做什么 |
|---|---|---|
| 当前持久化 key | FDB Tuple/Subspace 编码 | 不用 bincode 的端序选项替换 Tuple 的编码规则 |
| 需要 bincode 的 key 字段 | 固定宽度、大端配置 | 不与 value 共用全局配置；不假设任意复合结构都保持业务排序 |
| bincode value | 固定宽度、小端，沿用现有 VALUE_CODEC | 不因为某个字段也用于排序，就把所有 L/V/C/Lease value 改成大端 |
| Counter Add | FDB 要求的小端整数；固定操作数宽度 | 不跟随 key 的大端规则改变计数器 |
| versionstamp 偏移尾部 | FDB 要求的 u32 小端 | 不按 value 或 key 的通用 codec 重新解释 |
| CommitVersion | 保留原始 10 字节 | 不把字节数组再次整体做整数端序转换 |

`expire_at_ms` 的编码取决于所在位置：当前 Expiry key 中是 Tuple 整数，LeaseRecord value 中是小端 i64；若另有 bincode key 字段才采用 key codec。不要为尚不存在的 bincode key 路径新增闲置配置。

固定宽度大端对非负整数时间戳保持字节序排序，但原始有符号整数的二进制补码不自动保持跨负数/正数的数值排序；变长编码和字符串长度前缀也可能改变排序。需要有序整数时优先使用已有 Tuple 规则。

修改布局、长度、端序或关键语义必须更新 schema 校验并处理调用方与 golden。当前 schema=4，LeaseRecord 为 25 字节：截止时间 8 字节、状态 1 字节、req_id 16 字节；既有 L/V/C value 保持小端。schema 不匹配应明确拒绝，不尝试猜测解码。[来源 2、3；代码：[layout.rs](../../../kubefoundation-core/src/layout.rs)]

## 8. Range、分页与历史读取

- FDB 范围是 `[begin, end)`。单个完整 key 的排他续扫位置可使用 `key + 0x00`；这不是“整个前缀的上界”。前缀扫描使用 Subspace.range 或明确的 prefix successor。
- `get_range` 返回一个批次。即使使用 `StreamingMode::WantAll`，也不能忽略 `more()` 或认为必然一次读全。
- `limit` 限制返回条数，不保证事务总字节数、总生命周期或请求总内存有界。
- `KeySelector::last_less_than(end)` 可只定位历史 key，避免为了定位读取 payload；必须核对所选 key 没有越过目标子空间下界。
- FDB MVCC 不是无限期历史存储。项目的 V key 是应用主动保存的历史版本，与数据库内部保留的旧 read version 不是一回事。
- 项目 Range 跨事务固定应用 revision，由最新 L 与保留 V 重建历史视图；不能每页都改成读取当页“最新”。
- 引入物理 GC 时，要同步保证跨页快照及历史证据仍可读；历史已经不可恢复时应明确报错，不能静默漏对象。

当前 Range 的可见性与 payload 两个阶段分别使用 `buffered(SCAN_CONCURRENCY)` 保序限流。两个阶段各自的上限不是整个请求或整个进程唯一的在途读取上限；也不代替跨请求内存准入。[来源 1、2、3；代码：[store/range.rs](../../../kubefoundation-core/src/store/range.rs)]

## 9. 原子操作和事务预算

Atomic Add 解决的是同一提交内的原子更新，不解决“逻辑请求执行两次”。重复重放 Add 仍会重复扣减；必须与业务状态/附件的 tracked read 和同事务删除配合。

计数器的 Add 操作数宽度会影响补零、截断和溢出行为。本项目使用固定 8 字节，不能只因 value 的结构变化就改变宽度。

FDB 7.3 的默认事务大小上限为 10,000,000 字节，且该选项不能配置得更大。预算包括写入或变换的 key/value、clear range 边界以及读写冲突范围，不只是业务 payload；读取返回的所有 value 字节并不直接等于提交请求大小。单个 key/value 还受各自限制，分 chunk 也不能绕过事务总预算。

clear range 的事务大小主要计入边界，不计入被清除的全部数据字节；但它不产生每个对象的业务 DELETE 事件，也不保证磁盘立即释放。不要用 clear range 替代租约删除、Counter 更新、C 事件或恢复证据管理。[来源 2、3]

## 10. Rust Future、所有权与网络生命周期

### 10.1 FDB 返回内存的所有者

`FdbSlice`、`FdbValues` 持有原生 future，返回的数据借用依赖该所有者存活。不能保存裸指针或借用切片后先释放 owner。

binding 0.11.0 中：

- `FdbSlice` 和 `FdbValues` 支持 Send/Sync。
- 借用的 `FdbKeyValue` 包含原生指针；不能因为容器支持 Sync 就假设 `&FdbKeyValue` 能跨任意 await 传递。
- 页内并发可捕获 `&FdbValues` 和索引，在 await 前解码成 owned key/metadata，避免让单行借用跨 await 使 future 非 Send。
- 单 chunk 可用 `Bytes::from_owner(FdbSlice)` 保留所有权并零拷贝；多 chunk 需要拼接。零拷贝不允许跳过实际长度与元数据校验。

不要为绕过编译器给这些借用补 unsafe Send/Sync，也不要一律深拷贝所有 payload。[来源 6；代码：[store/range.rs](../../../kubefoundation-core/src/store/range.rs)]

### 10.2 FDB 网络不是 Tokio task

FDB C 客户端的 API 选择、网络初始化具有进程级约束，network loop 停止后不能在同一进程重新启动。Tokio runtime 负责应用异步任务，不替代 FDB network thread。

- `foundationdb::boot()` 返回 NetworkAutoStop；必须让它活到数据库操作和原生 futures 不再需要网络时。
- `Backend` 管理 Store 和 lessor；Store 只执行 FDB 操作，不 spawn 任务。
- 正常退出先停止 RPC 并结束请求，再停止、join lessor，释放持有 Store 的服务及其他引用，最后释放 FDB/network。
- `JoinHandle::abort` 或 Drop 不等于同步 join，也不证明在途提交已回滚。
- `Backend::open` 是当前进程的网络启动入口，不是可以关闭后无限重复调用的连接池工厂。
- 同进程的真实 FDB 测试通过共享 NetworkAutoStop 和生产使用的 bootstrap 路径测试逻辑重启；完整网络重启需要新进程，不能为测试增加生产开关。

来源：[1、6]；代码：[fdb.rs](../../../kubefoundation-core/src/fdb.rs)、[backend.rs](../../../kubefoundation-core/src/backend.rs)。

## 11. 修改前核对清单

- 写事务依赖的条件是否都是 tracked read？候选是否在实际写事务内重新验证？
- 提交可能未知时，是恢复原请求还是不安全重放？原结果和 req_id 是否保持？
- 未命中后的屏障是否同时覆盖“原事务先提交”和“原事务后提交”？
- TTL、Compact 或 GC 是否会删除唯一恢复证据？跨页历史读是否仍完整？
- key/value/FDB 专用参数的编码是否分开？变更是否需要 schema 门禁和 golden？
- 同事务多写是否覆盖 C/versionstamped key？Counter 是否会重复更新？
- 分页是否处理 more、边界、事务年龄及内存预算？
- task、Store、Database、future、NetworkAutoStop 的退出顺序是否明确？

测试按 [测试规范](../convention/testing.md) 执行：真实 FDB、随机 cluster_id 隔离；不清空共享数据，不添加模拟、故障注入、冒烟测试或生产测试钩子。正常提交、竞争和重启测试不是网络故障或时钟漂移验证；不得把未执行的检查写成已证明。

## 12. 来源与维护

固定版本来源优先；绑定或 API 升级、恢复协议、编码、证据回收及生命周期变化时同步核对此文。

1. [FoundationDB 7.3.79 C API 源文档](https://raw.githubusercontent.com/apple/foundationdb/7.3.79/documentation/sphinx/source/api-c.rst)：网络、事务、read version、范围读、on_error、冲突范围。
2. [FoundationDB 7.3.79 公共 API 语义](https://raw.githubusercontent.com/apple/foundationdb/7.3.79/documentation/sphinx/source/api-common.rst.inc)：提交未知、取消、snapshot、versionstamp、原子操作与 clear range。
3. [FoundationDB 7.3.79 options 定义](https://raw.githubusercontent.com/apple/foundationdb/7.3.79/fdbclient/vexillographer/fdb.options)：三个 error predicate、timeout、事务大小、Add 与 versionstamp 参数；AutomaticIdempotency 在该版本仍标为不适合一般使用，不能作为项目已具备恢复的依据。
4. [foundationdb 0.11.0 Transaction](https://docs.rs/foundationdb/0.11.0/foundationdb/struct.Transaction.html)：commit 消耗事务、on_error 返回重置事务、get_versionstamp 的完成时机。
5. [foundationdb 0.11.0 FdbError](https://docs.rs/foundationdb/0.11.0/foundationdb/struct.FdbError.html)：原生 predicate。
6. [foundationdb 0.11.0 binding 源码](https://docs.rs/crate/foundationdb/0.11.0/source/src/)：`api.rs` 的 NetworkAutoStop 与 `future.rs` 的所有权、Send/Sync 定义。
7. [FoundationDB Developer Guide](https://apple.github.io/foundationdb/developer-guide.html)：MVCC 窗口、冲突与 snapshot 解释；此链接为滚动文档，版本特定行为以 1—6 为准。
