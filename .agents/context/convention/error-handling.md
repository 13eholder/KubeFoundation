# 错误处理、重试与崩溃边界

> 来源核验状态：基于 `error.rs`、`fdb.rs`、`mvcc/*.rs`、`election/`、`util.rs`、`backend.rs`、`main.rs` 及单测/集成测试核验（核验日期：2026-11-26）；基础 FDB 事务错误语义见 [foundationdb.md](../domain/foundationdb.md)。

## 1. 错误类型与 gRPC 状态映射（已确立实现）

全部领域错误收敛于 [error.rs](../../../kubefoundation-core/src/error.rs) 的 `pub enum Error`（`thiserror::Error`）；向 `tonic::Status` 的映射收敛于 [service/error.rs](../../../kubefoundation-core/src/service/error.rs)（`into_status`），对外信息对标 etcd v3.6.5 错误文案并由 [tests/unit/error.rs](../../../kubefoundation-core/tests/unit/error.rs) 校验；二进制入口直接通过 `Error` 的 `Display` 格式化非 RPC 错误：

| `Error` 变体                                        | `tonic::Code`                          | 脱敏 / 映射规则                                                                                              |
| --------------------------------------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `Compacted` / `FutureRevision` / `LeaseTtlTooLarge` | `OutOfRange`                           | 固定 etcdserver 错误字符串                                                                                   |
| `LeaseNotFound`                                     | `NotFound`                             | 固定 etcdserver 错误字符串                                                                                   |
| `RequestTooLarge` / `Invalid(&'static str)` / `Config(String)` | `InvalidArgument`           | `RequestTooLarge` 固定映射 `"etcdserver: request is too large"`；校验错误携带静态原因描述；TOML 解析失败经 `Config(String)` 保留行列与字段详情 |
| `Timeout` / `LeadershipLost`                        | `Unavailable`                          | `FDB TRANSACTION_TIMED_OUT (1031)` 经 `From<FdbError>` 自动转为 `Error::Timeout`                             |
| `Unsupported(&'static str)`                         | `Unimplemented`                        | 明确标示未实现的 etcd API 子集字段                                                                           |
| `DataLoss(String)`                                  | `DataLoss`                             | 必须使用 `Error::data_loss(context, key)` 构造，仅输出 `fnv1a32(key)` 8 位十六进制摘要，禁止泄露原始用户 key |
| `Internal(String)`                                  | `Internal`                             | 内部状态异常或 schema 不匹配                                                                                 |
| `Fdb(FdbError)`                                     | `Aborted` / `Unavailable` / `Internal` | `NOT_COMMITTED (1020)` -> `Aborted`；`e.is_retryable()` -> `Unavailable`；其余 -> `Internal`                 |

特殊路径：[service/maintenance.rs](../../../kubefoundation-core/src/service/maintenance.rs) 的未实现 RPC 直接构造 `tonic::Status` 返回；[service/watch.rs](../../../kubefoundation-core/src/service/watch.rs) 的停服检测统一返回 `Status::unavailable("etcdserver: no leader")`；空 Watch 请求经 `into_status(Error::Invalid(...))` 统一映射；`WatchService` 的流内请求校验失败后向下游发送 `Err(Error)` 并立即结束对应流；[service/kv.rs](../../../kubefoundation-core/src/service/kv.rs) 中 `Range` 与 `Txn.failure`（`check_else_get`）共用 `check_read_options` 对齐基础非法/不支持参数映射。

## 2. 事务重试与未知提交收敛协议

### 2.1 重试上限、预算与分类原则

- 单次存储/选主操作尝试次数上限为 `MAX_ATTEMPTS = 6`（[fdb.rs](../../../kubefoundation-core/src/fdb.rs)）；所有 FDB 调用均使用二变体 `TxBudget` 有界预算：
  - `TxBudget::Op`：固定 `SINGLE_OP_TIMEOUT = 5s` 整体墙钟预算（覆盖单点读写、范围扫描单次读事务、CAS、选主观察/竞选、`LeaseGrant`、`Compact`、`CompactRevision`、`WatchHead`、`WatchBarrier`、`StorageStatus`、`ClusterMeta`）；
  - `TxBudget::Deadline(tokio::time::Instant)`：对齐上层绝对截止（`renew_once`、`step_down`），或经 `TxBudget::batch_op()` 设 `BATCH_OP_TIMEOUT = 10s` 硬护栏（`reclaim_step`、`revoke_lease_step`、`change_page`、`sync_change_page`）。
- FDB `TransactionOption::Timeout` 仅在事务创建时一次性设置（跨 `on_error()` 保留，以 `creationTime` 计时），绝不在重试循环内重设。`fdb::run_at` 对已在截止时刻完成的 `Err(err)` 原样透传确定性业务错误（不将其覆盖为可重试 `Error::Timeout`；可重试 `Error::Fdb` 由后续 `drive_retry` 统一按 `deadline` 截断为 `Error::Timeout`）。外部 Future 取消落入 `TxOutcome::Cancelled`；一旦 `tx.commit()` 与所需 `get_versionstamp()` 均已返回成功，立即以成功返回，绝不再因墙钟越线改判 `Error::Timeout`。
- 所有重试判断**必须**使用 `FdbError` 原生 predicate（`is_retryable()`、`is_retryable_not_committed()`、`is_maybe_committed()`），严禁自建可重试错误码白名单（[foundationdb.md](../domain/foundationdb.md) §4.1）；后台任务的瞬态重试统一经 `Error::is_transient()` 判定并配合 `util::BG_RETRY_BACKOFF`（100ms），由外层 `util::run_until_stop` 统一响应停服（竞选循环由外层 `campaign_until_leader` 使用 `wait_flag` 统一取消观察、竞选和退避等待）。

### 2.2 读写两类重试路径

| 路径                   | 入口                                                                                                     | 预处理 / 读取错误                                                                                                   | 提交错误                                                                                                                                                                                                |
| ---------------------- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 只读事务               | `Fdb::read`（[fdb.rs](../../../kubefoundation-core/src/fdb.rs)）                                         | 仅对 `Error::Fdb(e)` 且 `e.is_retryable()` 调用原生 `tx.on_error(e)` 退避重试，超次或超时返回 `Error::Timeout`     | 无提交                                                                                                                                                                                                  |
| 可重放写（`ReplaySafe`） | `Fdb::write`（`cluster_meta::ensure_cluster_meta`、`election::{try_campaign, renew_once, step_down}`、`Mvcc::reclaim_step`）与 `Fdb::write_stamped`（`Mvcc::conflict_barrier_revision(barrier_slots)`） | 仅对 `Error::Fdb(e)` 且 `e.is_retryable()` 调用 `tx.on_error(e)`，超次或超时返回 `Error::Timeout` | `is_retryable()` 调用 `on_error()` 重试（`try_campaign` 对同一 `owner` + `epoch` 幂等，已落盘重放直接收敛为赢主） |
| 写一次非幂等写（`AtMostOnce`） | `Fdb::write`（`compact`）、`Fdb::write_stamped`（`put_lease`）与 `Fdb::write_stamped_with_hook`（`cas_txn`、`revoke_lease_step`） | 同上                                                                                                                | 凡 `!error.is_maybe_committed()`（明确未提交，无论是否可重试）均先调用 `CommitHook::on_not_committed` 立即释放 `CommitGuard`；其中 `is_retryable_not_committed()` 继续调用 `on_error()` 重试，不可重试未提交错误直接返回；`is_maybe_committed()` 或 `get_versionstamp()` 失败/超时**禁止重放也不等待 `on_error()`**，活动 `CommitGuard` 析构累加 `barrier_slots` 并标 `UnknownCommit` 触发对应 `WriteBarrier` 槽位写冲突屏障恢复，立即返回 `Error::Timeout` |

明确未提交的错误回调必须在 `on_error()` 退避前经 `CommitHook::on_not_committed` 调用 `CommitGuard::release()` 释放旧尝试的 `CommitTracker` inflight 水位；不能把原生退避时间继续计作可能提交的在途区间。下一次尝试在 `on_before_commit`（`get_approximate_size().await` 之后、紧贴 `tx.commit()` 之前）重新登记，未知提交、版本戳失败及提交中的取消仍保留 `UnknownCommit` 保护。

### 2.3 选主幂等竞选与孤儿任期回收（[election/campaign.rs](../../../kubefoundation-core/src/election/campaign.rs)、[election/observe.rs](../../../kubefoundation-core/src/election/observe.rs)）

- `try_campaign` 采用 `WritePolicy::ReplaySafe`：若 `maybe_committed` 后重放读到 `owner == self_owner && epoch == target_epoch && ACTIVE`，直接返回已赢主结果；`lease_anchor` 锚定 `first_attempt` 保证自围栏边界严格保守。
- 若竞选在超时前提交但本进程未收到确认，外层回到 `observe_and_watch` 后读到同 `owner` 的 `ACTIVE` 孤儿任期（`owner == self_owner && state == LEADER_STATE_ACTIVE`），立即返回 `ObserveOutcome::Campaign` 触发 `try_campaign` 重新竞选并递增 `epoch`，无需等待完整 `lease_ms`。

### 2.4 选主与自围栏错误传播

- `campaign_until_leader` / `confirm_leader` / `run_renewer`（[election.rs](../../../kubefoundation-core/src/election.rs)）及 `compactor`、`lessor/reaper`、`watcher/publisher` 统一通过 `Error::is_transient()` 识别瞬态错误并退避重试；选主直至 `self_fence_ms` 耗尽或发现 `epoch`/`owner`/`state` 被抢占，随后调用 `leadership.fence.mark_lost()` 返回 `Error::LeadershipLost`（`ClusterSession::campaign` 在 `Backend::open_leader` 启动期间被取消或报错退出且围栏未失主时，亦主动调用 `election::step_down` 释放主任期并收敛指标）。`Mvcc::range`、`Mvcc::status`、`Mvcc::compact_revision`、`Mvcc::find_expired_leases` 与 Watch 水位/创建快照读取均在读事务内通过 `LeaderFence::check_read`（`snapshot = true`）校验 FDB `LeaderEpoch` 并在失主时立即 `mark_lost()` 返回 `Error::LeadershipLost`；`Mvcc::range` 同时在入口及跨窗口续扫边界检查本地 `fence.is_lost()` 快速拒绝旧任期新读窗口。
- 服务期间（含优雅排水）调用方必须持续轮询 `Backend::wait`（[backend.rs](../../../kubefoundation-core/src/backend.rs)）。`TaskGroup` 统一监听失主与后台任务退出，取得首个退出结果后广播停止；`shutdown` 收集其余失败，失主不覆盖具体任务错误。`Compactor::compact(..., physical = true)` 在停机或失主触发 `stop` 时亦立即中断等待并返回 `Error::LeadershipLost`。

## 3. 日志责任（现有实践）

- **进程入口**（[main.rs](../../../kubefoundation/src/main.rs)）：唯一配置全局 `tracing_subscriber::fmt().json().with_writer(std::io::stderr).init()`；记录启停里程碑并在失败时向 `stderr` 输出错误后返回 `ExitCode::FAILURE`。
- **核心库**（`kubefoundation-core`）：仅使用 `tracing::warn!` / `tracing::error!` 记录内部异常或隐式转换细节（配置解析失败、选主观察/抢占/续期瞬态错误、schema 版本不匹配）；**不在常规 RPC 错误返回路径重复打日志**，交由上层 gRPC 响应与调用方处理。

## 4. Panic 与 Abort 边界

- **FDB 网络线程退出边界**：底层 `NetworkAutoStop::drop` 停止 FDB 网络线程失败时会 `abort()`（[foundationdb-rust.md](../domain/foundationdb-rust.md) §1.2）；本仓库将 `NetworkAutoStop` 托管在进程级 `static` 单例中随进程存活，正常退出不触发其 `Drop` / `abort()` 路径。
- **Panic 传播**：`Backend::wait` / `shutdown` 与 `WatchStreamReceiver::recv` 遇到后台 Tokio 任务 panic 时通过 `std::panic::resume_unwind` 显式向上传播（[backend.rs](../../../kubefoundation-core/src/backend.rs)、[output.rs](../../../kubefoundation-core/src/watcher/output.rs)）；所有互斥锁（`CommitTracker`、`Watcher`、`Mvcc::page_counts`）在 poisoned 时直接 `.expect(...)`。
- **Fail-fast 不变量检查**：
  - 系统时钟早于 Unix epoch 或超过 `i64` 毫秒上限时在 `now_ms()` 中 `expect` 崩溃（[util.rs](../../../kubefoundation-core/src/util.rs)）；`RevisionCodec::to_commit()` 对负 `revision`、`RevisionCodec::shift()` 在 `commit_version < base` 或 47-bit 版本差（含 `+1` 余量）耗尽时直接 `assert!` 停服（[rev.rs](../../../kubefoundation-core/src/rev.rs)）；`Fdb::write_stamped` 在 `get_versionstamp()` 失败或超时时返回 `Error::Timeout`（不 panic）。

## 5. 存储校验边界

KF 将底层持久化数据的正确性委托给 FoundationDB。按校验目的决定是否保留读取和检查。

| 校验目的 | 处理原则 |
| --- | --- |
| 探测未读取的底层数据是否损坏 | 删除仅为此目的进行的额外读取和检查 |
| 确认实际读取的数据可正确解码 | 保留键值解码、versionstamp、所需分块的数量与长度等检查 |
| 防止并发修改或版本失配 | 保留冲突读、围栏和版本匹配检查 |
| 保证 MVCC 和 etcd 协议语义 | 保留相应的读取和检查 |
| 检查程序内部不变量 | 优先使用 `debug_assert!`，运行时安全或正确性依赖的检查仍须在发布构建中生效 |
| 重复验证已经确认的事实 | 在前提未变化时删除重复检查 |

实际读取的数据无法解码或缺少本次操作所需的分块时，返回 `Error::DataLoss`，禁止直接 `panic!`。使用 `Error::data_loss(context, key)` 构造错误，传入真实 key 或元数据名以输出脱敏摘要，禁止传空 key `&[]`。
