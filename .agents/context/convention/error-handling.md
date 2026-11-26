# 错误处理、重试与崩溃边界

> 来源核验状态：基于 `error.rs`、`fdb.rs`、`mvcc/*.rs`、`election/`、`util.rs`、`backend.rs`、`main.rs` 及单测/集成测试核验（核验日期：2026-11-26）；基础 FDB 事务错误语义见 [foundationdb.md](../domain/foundationdb.md)。

## 1. 错误类型与 gRPC 状态映射（已确立实现）

全部领域错误收敛于 [error.rs](../../../kubefoundation-core/src/error.rs) 的 `pub enum Error`（`thiserror::Error`）；向 `tonic::Status` 的映射收敛于 [service/error.rs](../../../kubefoundation-core/src/service/error.rs)（`to_status`），对外信息对标 etcd v3.6.5 错误文案并由 [tests/unit/error.rs](../../../kubefoundation-core/tests/unit/error.rs) 校验；二进制入口直接通过 `Error` 的 `Display` 格式化非 RPC 错误：

| `Error` 变体                                        | `tonic::Code`                          | 脱敏 / 映射规则                                                                                              |
| --------------------------------------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `Compacted` / `FutureRevision` / `LeaseTtlTooLarge` | `OutOfRange`                           | 固定 etcdserver 错误字符串                                                                                   |
| `LeaseNotFound`                                     | `NotFound`                             | 固定 etcdserver 错误字符串                                                                                   |
| `Invalid(&'static str)`                             | `InvalidArgument`                      | 携带静态原因描述                                                                                             |
| `Timeout` / `LeadershipLost`                        | `Unavailable`                          | `FDB TRANSACTION_TIMED_OUT (1031)` 经 `From<FdbError>` 自动转为 `Error::Timeout`                             |
| `Unsupported(&'static str)`                         | `Unimplemented`                        | 明确标示未实现的 etcd API 子集字段                                                                           |
| `DataLoss(String)`                                  | `DataLoss`                             | 必须使用 `Error::data_loss(context, key)` 构造，仅输出 `fnv1a32(key)` 8 位十六进制摘要，禁止泄露原始用户 key |
| `Internal(String)`                                  | `Internal`                             | 内部状态异常或 schema 不匹配                                                                                 |
| `Fdb(FdbError)`                                     | `Aborted` / `Unavailable` / `Internal` | `NOT_COMMITTED (1020)` -> `Aborted`；`e.is_retryable()` -> `Unavailable`；其余 -> `Internal`                 |

特殊路径：[service/maintenance.rs](../../../kubefoundation-core/src/service/maintenance.rs) 的未实现 RPC 及 [service/watch.rs](../../../kubefoundation-core/src/service/watch.rs) 的停服/空请求检测直接构造 `tonic::Status` 返回；`WatchService` 的流内请求校验失败后向下游发送 `Err(Error)` 并立即结束对应流。

## 2. 事务重试与未知提交收敛协议

### 2.1 重试上限、预算与分类原则

- 单次存储/选主操作重试上限默认为 `max_attempts = 6`（[fdb.rs](../../../kubefoundation-core/src/fdb.rs)）；单点操作受内部常量 `SINGLE_OP_TIMEOUT = 5s` 整体墙钟预算限制（覆盖最多 6 次尝试、退避、`commit` 与 `get_versionstamp`）；`renew_once` 与 `step_down` 通过共享绝对截止 `TxBudget::Deadline` 对齐上层剩余预算，`resolve_campaign` 通过 `WriteTx::into_deadline_only` 使用 `TxBudget::DeadlineOnly`（仅限绝对截止不限次数），均在事务创建时一次性设置 FDB `TransactionOption::Timeout`。外部 Future 取消落入 `TxOutcome::Cancelled`。
- 范围扫描 `RangeScan`（非单点）与后台批量操作（`reclaim_step`、`revoke_lease_step`、`resolve_watch_values`、`change_page`、`sync_change_page`）使用 `TxBudget::Unbounded`（分别受各自单事务时长/轮次上限或外层调度约束）。
- 所有重试判断**必须**使用 `FdbError` 原生 predicate（`is_retryable()`、`is_retryable_not_committed()`、`is_maybe_committed()`），严禁自建可重试错误码白名单（[foundationdb.md](../domain/foundationdb.md) §4.1）。

### 2.2 读写两类重试路径

| 路径                   | 入口                                                                                                     | 预处理 / 读取错误                                                                                                   | 提交错误                                                                                                                                                                                                |
| ---------------------- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 只读事务               | `Fdb::read_tx` / `ReadTx::step`（[fdb.rs](../../../kubefoundation-core/src/fdb.rs)）                     | 仅对 `Error::Fdb(e)` 且 `e.is_retryable()` 调用原生 `tx.on_error(e)` 退避重试，超次或超时返回 `Error::Timeout`     | 无提交                                                                                                                                                                                                  |
| 可重放写（`ReplaySafe`） | `cluster_meta::ensure_cluster_meta` / `election::{observe_and_watch, renew_once, step_down, resolve_campaign}`、`Mvcc::{revoke_lease_step, reclaim_step, conflict_barrier_revision}` | `WriteTx::step`：仅对 `Error::Fdb(e)` 且 `e.is_retryable()` 调用 `tx.on_error(e)`，超次或超时返回 `Error::Timeout` | `is_retryable()` 调用 `on_error()` 重试；`revoke_lease_step` 若遇 `CommitEvidence::StampMissing`（已提交但 `get_versionstamp()` 失败）则不重放业务写，交由活动 `CommitGuard` 析构标 `UnknownCommit` 触发屏障恢复 |
| 写一次非幂等写（`AtMostOnce`） | `Mvcc::{cas_txn, put_lease, compact}`                                                                    | `WriteTx::step` 同上                                                                                                | 仅 `is_retryable_not_committed()` 重试；`StepOutcome::CommitUnknown`（`is_maybe_committed()` 或已提交但 `get_versionstamp()` 失败/超时）**禁止重放也不等待 `on_error()`**，仅已登记 `CommitGuard` 的写入（`cas_txn`）按 `in_commit` 标 `UnknownCommit`（`put_lease`、`compact` 不登记 guard），立即返回 `Error::Timeout` |
| 内部选主竞选           | `election::try_campaign`                                                                                 | 经 `WriteTx::step` 驱动，初始竞选阶段受 `SinglePoint`（5s）预算限制                                                 | `is_retryable_not_committed()` 重试；`StepOutcome::CommitUnknown`（`is_maybe_committed()`）经 `WriteTx::into_deadline_only` 转入固定 5s `CAMPAIGN_RESOLVE_TIMEOUT` 的 `resolve_campaign` 收敛（复用同一 `TxOp::ElectionCampaign` 指标与 `Meta::LeaderEpoch` 屏障键） |

明确未提交的错误回调必须在 `on_error()` 退避前释放旧尝试的 `CommitStatus` inflight 水位；不能把原生退避时间继续计作可能提交的在途区间。下一次尝试重新登记，未知提交、版本戳失败及提交中的取消仍保留 `UnknownCommit` 保护。

### 2.3 选主未知提交收敛（[election/campaign.rs](../../../kubefoundation-core/src/election/campaign.rs)）

- 当 `try_campaign` 遇到 `StepOutcome::CommitUnknown` 时，经 `WriteTx::into_deadline_only` 转入 `resolve_campaign` 对 `Meta::LeaderEpoch` 执行非快照读探查与写冲突空屏障提交，并在固定 5s 墙钟上限内收敛（赢主、已被抢占或超时返回 `Error::Timeout` 回到外层 `observe_and_watch`）。

### 2.4 选主与自围栏错误传播

- `campaign_until_leader` / `confirm_leader` / `renew_loop`（[election.rs](../../../kubefoundation-core/src/election.rs)）将 `Error::Timeout` 与 `FdbError::is_retryable()` 视为瞬态错误并退避重试，直至 `self_fence_ms` 耗尽或发现 `epoch`/`owner`/`state` 被抢占，随后调用 `leadership.fence.mark_lost()` 返回 `Error::LeadershipLost`。
- `Backend::wait`（[backend.rs](../../../kubefoundation-core/src/backend.rs)）通过 `LeaderFence::wait_lost` 监听 `leadership.lost` 与四个后台任务句柄；任一后台任务返回 `Err` 或意外 `Ok(())` 均触发 `request_shutdown()` 并向上返回错误促使进程退出。

## 3. 日志责任（现有实践）

- **进程入口**（[main.rs](../../../kubefoundation/src/main.rs)）：唯一配置全局 `tracing_subscriber::fmt().json().with_writer(std::io::stderr).init()`；记录启停里程碑并在失败时向 `stderr` 输出错误后返回 `ExitCode::FAILURE`。
- **核心库**（`kubefoundation-core`）：仅使用 `tracing::warn!` / `tracing::error!` 记录内部异常或隐式转换细节（配置解析失败、选主观察/抢占/续期瞬态错误、schema 版本不匹配）；**不在常规 RPC 错误返回路径重复打日志**，交由上层 gRPC 响应与调用方处理。

## 4. Panic 与 Abort 边界

- **进程级 Abort**：`NetworkAutoStop::drop` 停止 FDB 网络线程失败时由底层绑定 `abort()`（[foundationdb-rust.md](../domain/foundationdb-rust.md) §1.2）。
- **Panic 传播**：`Backend::wait` / `shutdown` 与 `watcher::forward` 遇到后台 Tokio 任务 panic 时通过 `std::panic::resume_unwind` 显式向上传播（[backend.rs](../../../kubefoundation-core/src/backend.rs)、[forward.rs](../../../kubefoundation-core/src/watcher/forward.rs)）；所有互斥锁（`CommitStatus`、`PublishGate`、`Mvcc::page_counts`）在 poisoned 时直接 `.expect(...)`。
- **Fail-fast 不变量检查**：
  - `put_lease` 在 `AtMostOnce` 提交路径缺失 `versionstamp` 时触发 `expect` fail-fast。
  - 系统时钟早于 Unix epoch 或超过 `i64` 毫秒上限时在 `now_ms()` 中 `expect` 崩溃（[util.rs](../../../kubefoundation-core/src/util.rs)）。

## 5. 持久化损坏规范

- **已确立规范（持久化损坏返回 `Error::DataLoss`）**：
  - 持久化数据损坏（键/值反序列化失败、versionstamp 非法、chunk 缺失或长度不匹配、悬空租约到期索引或索引时间戳不匹配等）**必须**返回 `Error::DataLoss`（通过 `Error::data_loss(context, key)` 构造并传入真实 key 或元数据名以输出脱敏摘要，禁止传空 key `&[]`），禁止对持久化读取损坏路径直接 `panic!`。
