# FoundationDB 领域知识

本文仅记录 **FoundationDB 7.3.79 数据库内核语义与通用使用协议**，不绑定具体上层业务或语言绑定细节。Rust 客户端绑定（`foundationdb 0.11.0`）细节见 [foundationdb-rust.md](./foundationdb-rust.md)。

## 1. 数据模型与存储本质

FoundationDB 是按 **key 原始字节字典序**排列的分布式事务 KV 数据库：

- key 和 value 都是无结构字节串；数据库本身不理解结构化记录、应用版本号、对象租约或选主状态。
- 数据库**不提供服务端自动 TTL 过期删除**，也不向应用客户端提供与连接绑定的临时节点（Ephemeral Node）或服务端管理租约。
- 集群内部的高可用与协调服务于存储节点自身，应用层所需的选主、租约与历史保留均需通过 KV 模型与事务冲突协议构建。

## 2. 事务模型与 MVCC 读视图

FoundationDB 提供 **Strict Serializability（严格可串行化）** 与乐观并发控制（OCC）：

1. **Read Version 固定时机**：新建事务对象不会立即固定读版本；事务在**第一次读取操作**或显式调用 `get_read_version` 时向集群获取 read version（RV）。
2. **快照一致性**：同一事务内的全部读取基于同一个 RV，观测到所有在获取 RV 前已确认提交的写入。
3. **Read-Your-Writes（RYW）**：默认启用；事务内的后续读取会看到本事务先前的 `set`、`clear` 或未覆盖的修改。
4. **只读事务与跨事务视图**：只读事务无需 commit；但多个独立只读事务各自获取不同 RV，不能直接拼成一个跨事务一致快照，多页/多事务一致视图需在应用层固定逻辑版本或状态边界。
5. **MVCC 历史窗口**：存储引擎仅保留短暂的 MVCC 历史窗口（通常按约 5 秒设计，非精确可用承诺）。长事务或复用过老 RV 会失败并返回 `transaction_too_old`。

## 3. 读写语义与冲突范围

FDB 通过在提交阶段检查 **read conflict ranges** 与 **write conflict ranges** 的交集来保证可串行化：

| 操作 | 冲突范围行为 | 语义说明 |
|---|---|---|
| 普通读（`snapshot = false`） | 自动建立对应 key/range 的 read conflict range | 用于条件读取、CAS 比较、状态校验 |
| Snapshot 读（`snapshot = true`） | **不**建立 read conflict range | 读到一致快照，但不约束后续提交；修改前须普通读复核条件 |
| `set` / `clear` / `clear_range` | 自动建立 write conflict range | 盲写同一 key 不会互相冲突，不等于自动执行 CAS |
| 显式冲突范围（`add_conflict_range`） | 仅添加读或写冲突范围，不实际读写数据 | 用于恢复屏障或只锁逻辑条件边界 |
| 原子操作（`Add` 等） | 仅建立 write conflict range，不建立 read conflict range | 提交时在服务器端原子变换，适合高频计数；与同 key 普通读混用会抵消无冲突优势 |

关键约束：

1. **冲突具有提交顺序**：后提交事务的 read conflict range 与自其 RV 之后已提交事务的 write conflict range 相交时，后提交事务失败并报 `not_committed`。
2. **RYW 与冲突范围顺序**：若先在事务中写入某 key，再以普通读或显式读冲突覆盖同一 key，RYW 层可能不再向服务器发送期望的读冲突范围。附加 read conflict range 应在相关写入之前完成。
3. **范围读取的冲突边界**：带 `limit` 的范围扫描只将读冲突覆盖到实际返回的边界 key（或结果集边界），不会自动锁定整个未扫描到的尾部命名空间。

## 4. 事务错误、重试与未知提交

### 4.1 三个原生 Error Predicate

应始终通过原生 `fdb_error_predicate` 分类错误，而不是手写错误码映射表：

| Predicate | 含义 | 正确处理 |
|---|---|---|
| `retryable_not_committed` | 明确未提交，且属于可重试瞬态冲突/故障 | 调用 `on_error` 退避重置后，从头重新读取条件并执行业务判断 |
| `maybe_committed` | 提交结果未知（事务可能已落地，也可能未落地或仍在途中） | **不能直接重放非幂等写**；要么立即终止重放并向调用方返回未知/超时错误（`AtMostOnce`），要么仅在具备明确幂等屏障键时查证提交证据与执行收敛协议 |
| `retryable` | 包含上述两类（只要 FDB 认为可经 `on_error` 继续使用事务对象即返回 true） | 不是“业务肯定未执行”的证明 |
| 均不满足 | 不可恢复错误（应用错误、参数非法或严重系统异常） | 向上返回失败，不盲目重试 |

### 4.2 `on_error` 与取消语义

- `on_error` 负责指数退避并重置事务状态，但它**同样接受** `maybe_committed` 错误；`on_error` 成功不证明原事务未提交。
- `reset()` 或 `cancel()` 只重置/取消客户端本地状态，**不能撤销已经提交或已发往服务端且在途的 commit**。
- 事务重试不会回滚内存状态、网络发包或磁盘文件等外部副作用。
- 重试必须重新读取全部业务判断条件，不能沿用上一轮的旧读取结果。

### 4.3 提交不确定性（`commit_unknown_result`）的收敛协议

当客户端无法确认带有副作用或非幂等写入（例如分配唯一 ID、CAS 条件修改）是否成功时，不能只因“查不到写入证据”就立即重试，因为原事务 $O$ 可能仍在提交途中。

设原事务为 $O$，恢复查证事务为 $R$：

| 竞态顺序 | 必须具备的保护 |
|---|---|
| $O$ 在 $R$ 读视图前已提交 | 凭证/证据存在于数据库，$R$ 能直接查回原结果 |
| $O$ 在 $R$ 读取后、$R$ 提交前落地 | $R$ 对凭证范围执行了 tracked read（`snapshot = false`），与 $O$ 的写入冲突阻止 $R$ 误判未命中 |
| $R$ 先提交屏障，$O$ 随后尝试落地 | $R$ 对同一凭证范围添加 write conflict range 并提交空屏障事务；因 $O$ 在写凭证前也添加了 read conflict range，屏障提交后 $O$ 必因冲突失败 |

注意：
- **仅在 $O$ 与 $R$ 双方对同一凭证范围对称施加冲突保护时，空屏障才能阻断后续落地**；写任意无关 key 不充分。
- **恢复证据不能被提前回收**：屏障只能阻止 $O$ 今后提交，不能证明 $O$ 过去从未提交；若证据已提前删除，“未命中 + 屏障成功”会导致重复执行。

### 4.4 三种不同的时间边界

- **MVCC 历史窗口（~5s）**：决定单个读视图有效时长。
- **Transaction Timeout**：客户端可设置的事务取消期限；超时取消同样可能产生已提交但客户端不知情的写入。
- **应用/RPC 超时或 Future 取消**：调用方停止等待不代表服务端未写入或已回滚。

## 5. 事务大小限制、原子操作、Versionstamp 与 Watch

### 5.1 事务大小预算

- FDB 7.3 单事务总大小硬上限为 **10,000,000 字节**，无法通过配置调大。
- 预算统计写入/变换的 key 与 value、`clear_range` 边界以及全部 read/write conflict ranges（不只是业务 payload）。
- `clear_range` 事务大小主要计入起止边界，不计入被清除范围的全部历史字节；但磁盘空间由后台异步回收，且 `clear_range` 不生成逐 key 事件。

### 5.2 原子操作

- `Add` 等原子操作在服务端提交时执行，使用 **小端定长整数** 语义（注意操作数长度影响补零、截断与溢出行为，不得随意改变字长）。
- 原子操作本身不防“同一逻辑请求因未知提交被重放两次”，非幂等场景遇到 `maybe_committed` 时严禁盲目重放（应终止返回未知错误，或在具备屏障键时执行恢复协议）。

### 5.3 Versionstamp

- **原生 versionstamp（10 字节）**：前 8 字节为大端 `commit_version`，后 2 字节为同一 commit version 内的批内事务顺序值。
- **Tuple Versionstamp（12 字节内容）**：10 字节事务提交版本 + 2 字节由应用指定的 `user_version`（非自动递增序列）。
- 同一个写事务内所有 versionstamped mutations 获得相同的 10 字节原生提交版本。
- `SetVersionstampedKey` / `SetVersionstampedValue` 的参数末尾须附加 **4 字节小端偏移**（`u32 LE`）；提交时 FDB 移除尾部 4 字节，并在指定偏移处替换为 10 字节提交版本。
- 在同一事务提交前读取已被自己以 versionstamped mutation 写入的 key/范围，可能触发 `accessed_unreadable`。
- 只读事务（或所有写均无实际变更而被优化成只读的事务）不会分配有效的提交 versionstamp。

### 5.4 Watch

- `watch(key)` 用于异步监听单个 key 的值变更。
- 比较基准是**创建 watch 所在事务的读视图（或该事务自身对它的先前写入）**；若值修改后又改回原值，watch 可能不触发。
- 创建 watch 的事务**必须成功 `commit()`** 才会激活服务端监听；提交失败或遇未知提交会使 watch 报错（如 `commit_unknown_result`），未提交前销毁/重置事务会使 watch 报错 `transaction_cancelled`。
- 若事务启用了 `READ_YOUR_WRITES_DISABLE`，禁止创建 watch（报 `watches_disabled`）。
- 单个数据库连接默认最多同时存在 **10,000** 个未触发的 watch（可通过 `MAX_WATCHES` 调整，超限报 `too_many_watches`）。

## 6. Range 分页、KeySelector 与编码约定

- **左闭右开区间**：FDB 所有范围均遵循 `[begin, end)`。单个完整 key 的排他后继为 `key + 0x00`；整个前缀的上界应使用前缀后继（如 Tuple Subspace range）而非仅追加 `0x00`。
- **分批返回**：`get_range` 单次仅返回网络与大小预算内的一批结果，即使使用 `StreamingMode::WantAll` 也必须检查 `more` 标志循环续扫。
- **`KeySelector`**：`first_greater_or_equal`、`first_greater_than`、`last_less_or_equal`、`last_less_than` 等允许偏移定位，避免为找边界而读取整个 payload；使用后须校验返回 key 未越出目标逻辑子空间上下界。历史分块的元数据读取以版本子空间下界的 `first_greater_or_equal` 校验末块键。
- **字节序与编码**：Tuple Layer 对整数、字节串、字符串及 Versionstamp 的编码天然保序；自定义二进制结构若需参与 key 字典序比较，须显式采用固定宽度大端（且有符号补码不直接跨越正负保序），普通 value 编码与 key 编码职责应清晰分离。

## 7. 参考来源

1. [FoundationDB 7.3.79 C API 源文档](https://raw.githubusercontent.com/apple/foundationdb/7.3.79/documentation/sphinx/source/api-c.rst)
2. [FoundationDB 7.3.79 公共 API 语义](https://raw.githubusercontent.com/apple/foundationdb/7.3.79/documentation/sphinx/source/api-common.rst.inc)
3. [FoundationDB 7.3.79 Developer Guide](https://raw.githubusercontent.com/apple/foundationdb/7.3.79/documentation/sphinx/source/developer-guide.rst)
4. [FoundationDB 7.3.79 options 定义](https://raw.githubusercontent.com/apple/foundationdb/7.3.79/fdbclient/vexillographer/fdb.options)（含三个 error predicate、事务大小限制及 `AutomaticIdempotency` 状态说明）
