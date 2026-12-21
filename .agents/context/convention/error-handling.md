# 错误处理、重试与校验边界

FDB 事务错误与未知提交的底层内核语义见 [foundationdb.md](../domain/foundationdb.md#4-事务错误重试与未知提交)。

## 1. 领域错误与 gRPC 状态映射

全部领域错误收敛于 [error.rs](../../../kubefoundation-core/src/error.rs) 的 `pub enum Error`；向 `tonic::Status` 的映射统一收敛于 [service/error.rs](../../../kubefoundation-core/src/service/error.rs)（`into_status`），对外文案对标 etcd v3.6.5：

| `Error` 变体 | `tonic::Code` | 映射与脱敏规则 |
| --- | --- | --- |
| `Compacted` / `FutureRevision` / `LeaseTtlTooLarge` | `OutOfRange` | 固定 etcdserver 错误字符串 |
| `LeaseNotFound` | `NotFound` | 固定 etcdserver 错误字符串 |
| `RequestTooLarge` / `Invalid(&'static str)` / `Config(String)` | `InvalidArgument` | `RequestTooLarge` 映射 `"etcdserver: request is too large"`；`Config` 保留 TOML 解析详情 |
| `Timeout` / `LeadershipLost` | `Unavailable` | FDB `TRANSACTION_TIMED_OUT (1031)` 经 `From<FdbError>` 转为 `Error::Timeout` |
| `Unsupported(&'static str)` | `Unimplemented` | 标示未支持的 etcd API 子集操作或字段 |
| `DataLoss(String)` | `DataLoss` | 必须使用 `Error::data_loss(context, key)` 构造，仅输出 `fnv1a32(key)` 8 位十六进制摘要，禁止泄露原始 key |
| `Internal(String)` | `Internal` | 内部状态异常或 schema 不匹配 |
| `Fdb(FdbError)` | `Aborted` / `Unavailable` / `Internal` | `NOT_COMMITTED (1020)` → `Aborted`；`e.is_retryable()` → `Unavailable`；其余 → `Internal` |

特殊入口说明：
- [service/watch.rs](../../../kubefoundation-core/src/service/watch.rs) 的停服排水拒绝返回 `Status::unavailable("etcdserver: no leader")`；流内入参校验失败经 `into_status` 映射并立即终止该流。
- [service/maintenance.rs](../../../kubefoundation-core/src/service/maintenance.rs) 与 [service/lease.rs](../../../kubefoundation-core/src/service/lease.rs) 的未实现 RPC 同样统一经 `into_status(Error::Unsupported(...))` 返回。

## 2. 事务预算、重试与未知提交协议

### 2.1 预算与分类红线

- 单次存储/选主操作最多尝试 `MAX_ATTEMPTS = 6` 次（[fdb.rs](../../../kubefoundation-core/src/fdb.rs)）；所有 FDB 调用均受有界 `TxBudget` 约束：
  - `TxBudget::Op`：`5s` 整体墙钟预算（常规读写、CAS、选主、租约授予、逻辑压缩、水位查询等）。
  - `TxBudget::Deadline(Instant)`：对齐上层绝对截止（续期、卸任），或 `TxBudget::batch_op()`（`10s` 硬护栏，用于物理回收、租约批量回收、Watch 变更日志回读）。
- FDB `TransactionOption::Timeout` 仅在创建事务时设置一次（跨 `on_error()` 保留），绝不在重试循环中重设。确定性业务错误原样透传，不被截止时间覆盖为 `Error::Timeout`；一旦 `commit()` 与所需 `get_versionstamp()` 均成功，立即返回成功，不再反悔超时。
- 所有重试判定**必须**使用 `FdbError` 原生 predicate（`is_retryable()`、`is_retryable_not_committed()`、`is_maybe_committed()`），严禁自建可重试错误码白名单；后台循环瞬态退避统一经 `Error::is_transient()` 判定并响应停服信号。

### 2.2 三类执行路径

| 路径 | 入口 | 读取/准备期错误 | 提交期错误 |
| --- | --- | --- | --- |
| 只读事务 | `Fdb::read` | 仅对 `Error::Fdb(e)` 且 `e.is_retryable()` 调 `tx.on_error(e)` 退避重试，超次/超时返回 `Error::Timeout` | 无提交 |
| 可重放写（`ReplaySafe`） | `Fdb::write` / `Fdb::write_stamped`（元数据引导、选主/续期/卸任、物理回收、冲突屏障） | 同上 | `is_retryable()` 调 `on_error()` 重试（要求写入逻辑自身幂等） |
| 至多一次写（`AtMostOnce`） | `Fdb::write`（逻辑压缩）、`Fdb::write_stamped`（租约授予）、`Fdb::write_stamped_with_hook`（CAS、租约回收） | 同上 | 凡 `!e.is_maybe_committed()`（明确未提交）先触发 `CommitHook::on_not_committed` 立即释放 `CommitGuard`；其中 `is_retryable_not_committed()` 继续 `on_error()` 重试，其余直接返回；`is_maybe_committed()` 或 `get_versionstamp()` 失败/超时**禁止重放也不调 `on_error()`**，活动 `CommitGuard` 析构标记脏屏障槽并触发 `UnknownCommit` 恢复，立即返回 `Error::Timeout` |

- `CommitGuard` 必须在事务大小检查之后、紧贴 `commit()` 之前登记；明确未提交时必须在 `on_error()` 退避之前释放，避免把退避时间计入在途提交窗口。
- 选主与读写围栏：所有写路径与后台回收经非快照 `LeaderFence` 校验，所有只读入口经零冲突快照读校验 `LeaderEpoch`；检测到失主或自围栏超时即标记失主并返回 `Error::LeadershipLost`，由 `Backend::wait` 统一驱动停服。

## 3. 日志、Panic 与 Abort 边界

- **日志责任**：仅进程入口 [main.rs](../../../kubefoundation/src/main.rs) 初始化全局 JSON `tracing_subscriber`（输出至 `stderr`）；核心库仅用 `tracing::warn!` / `tracing::error!` 记录内部异常，不在常规 RPC 错误返回路径重复打日志。
- **FDB 网络线程边界**：FDB 网络线程停机失败，或进程退出兜底时仍残留未释放的 FDB 句柄，均直接 `abort()`，详见 [foundationdb-rust.md](../domain/foundationdb-rust.md#12-networkautostop-与进程约束)。
- **Panic 与 Fail-fast 边界**：
  - 后台任务或 Watch 会话任务 panic 经 `std::panic::resume_unwind` 向上传播；互斥锁 poisoned 时直接 `.expect(...)`。
  - 系统时钟异常（`now_ms()`）或 `RevisionCodec` 负 revision / 47-bit 版本空间耗尽时直接 fail-fast；`get_versionstamp()` 失败或超时返回 `Error::Timeout`（不 panic）。

## 4. 存储校验边界

KF 将底层持久化数据的正确性委托给 FoundationDB。按校验目的决定是否保留读取和检查：

| 校验目的 | 处理原则 |
| --- | --- |
| 探测未读取的底层数据是否损坏 | 删除仅为此目的进行的额外读取和检查 |
| 确认实际读取的数据可正确解码 | 保留键值解码、versionstamp、所需分块的数量与长度等检查 |
| 防止并发修改或版本失配 | 保留冲突读、围栏和版本匹配检查 |
| 保证 MVCC 和 etcd 协议语义 | 保留相应的读取和检查 |
| 检查程序内部不变量 | 优先使用 `debug_assert!`，运行时安全或正确性依赖的检查仍须在发布构建中生效 |
| 重复验证已经确认的事实 | 在前提未变化时删除重复检查 |

实际读取的数据无法解码或缺少本次操作所需的分块时，返回 `Error::DataLoss`，禁止直接 `panic!`。使用 `Error::data_loss(context, key)` 构造错误，传入真实 key 或元数据名以输出脱敏摘要，禁止传空 key `&[]`。
