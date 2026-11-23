# 错误处理、重试与崩溃边界

> 来源核验状态：基于 `error.rs`、`fdb.rs`、`store/*.rs`、`election.rs`、`backend.rs`、`main.rs` 及单测/集成测试核验（核验日期：2026-11-17）；基础 FDB 事务错误语义见 [foundationdb.md](../domain/foundationdb.md)。

## 1. 错误类型与 gRPC 状态映射（已确立实现）

全部领域错误收敛于 [error.rs](../../../kubefoundation-core/src/error.rs) 的 `pub enum Error`（`thiserror::Error`）；向 `tonic::Status` 的映射收敛于 [service/error.rs](../../../kubefoundation-core/src/service/error.rs)（`to_status`），对外信息对标 etcd v3.6.5 错误文案并由 [tests/unit/error.rs](../../../kubefoundation-core/tests/unit/error.rs) 校验；二进制入口直接通过 `Error` 的 `Display` 格式化非 RPC 错误：

| `Error` 变体                                        | `tonic::Code`                          | 脱敏 / 映射规则                                                                                              |
| --------------------------------------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `Compacted` / `FutureRevision` / `LeaseTtlTooLarge` | `OutOfRange`                           | 固定 etcdserver 错误字符串                                                                                   |
| `LeaseNotFound`                                     | `NotFound`                             | 固定 etcdserver 错误字符串                                                                                   |
| `RequestTooLarge` / `Invalid(&'static str)`         | `InvalidArgument`                      | `Invalid` 携带静态原因描述                                                                                   |
| `Timeout` / `LeadershipLost`                        | `Unavailable`                          | `FDB TRANSACTION_TIMED_OUT (1031)` 经 `From<FdbError>` 自动转为 `Error::Timeout`                             |
| `Unsupported(&'static str)`                         | `Unimplemented`                        | 明确标示未实现的 etcd API 子集字段                                                                           |
| `DataLoss(String)`                                  | `DataLoss`                             | 必须使用 `Error::data_loss(context, key)` 构造，仅输出 `fnv1a32(key)` 8 位十六进制摘要，禁止泄露原始用户 key |
| `Internal(String)`                                  | `Internal`                             | 内部状态异常或 schema 不匹配                                                                                 |
| `Fdb(FdbError)`                                     | `Aborted` / `Unavailable` / `Internal` | `NOT_COMMITTED (1020)` -> `Aborted`；`e.is_retryable()` -> `Unavailable`；其余 -> `Internal`                 |

特殊路径：[service/maintenance.rs](../../../kubefoundation-core/src/service/maintenance.rs) 的未实现 RPC 及 [service/watch.rs](../../../kubefoundation-core/src/service/watch.rs) 的停服/空请求检测直接构造 `tonic::Status` 返回；`WatchService` 的流内请求校验失败后向下游发送 `Err(Error)` 并立即结束对应流。

## 2. 事务重试与未知提交收敛协议

### 2.1 重试上限与分类原则

- 单次存储/选主操作重试上限统一为 `MAX_ATTEMPTS = 6`（[fdb.rs](../../../kubefoundation-core/src/fdb.rs)）。
- 所有重试判断**必须**使用 `FdbError` 原生 predicate（`is_retryable()`、`is_retryable_not_committed()`、`is_maybe_committed()`），严禁自建可重试错误码白名单（[foundationdb.md](../domain/foundationdb.md) §4.1）。

### 2.2 读写两类重试路径

| 路径                   | 入口                                                                                                     | 预处理 / 读取错误                                                                                                   | 提交错误                                                                                                                                                                                                |
| ---------------------- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 只读事务               | `Fdb::read`（[fdb.rs](../../../kubefoundation-core/src/fdb.rs)）                                         | `e.is_retryable()` 且 `attempts < MAX_ATTEMPTS` 时重建事务重试                                                      | 无提交                                                                                                                                                                                                  |
| 幂等可重放写           | `cluster_meta::ensure_cluster_meta` / `election::{renew_once, step_down}`、`Store::clear_receipts` / `reap_lease` | `retry_write`：仅对 `Error::Fdb(e)` 且 `e.is_retryable()` 调用 `tx.on_error(e)`，第 6 次仍失败返回 `Error::Timeout` | `retry_commit`：仅对 `error.is_retryable()` 调用 `error.on_error()`                                                                                                                                     |
| 非幂等写（禁止盲重放） | `Store::cas_txn`、`Store::grant_lease`、`Store::compact`、`election::try_campaign`                       | `retry_write` 同上                                                                                                  | `is_retryable_not_committed()` 走 `retry_commit`；`is_maybe_committed()`（或已提交但 `get_versionstamp()` 失败）**禁止重放业务写**，必须转入 `resolve_receipt` / `resolve_compact` / `resolve_campaign` |

### 2.3 未知提交收敛（[store.rs](../../../kubefoundation-core/src/store.rs)）

- 在写入端，`prepare_receipt` 对 `SUB_RECEIPT` 凭证 key 施加 `ConflictRangeType::Read` 并原子写入版本戳（`SetVersionstampedValue`）。
- 在恢复端，`resolve_receipt` 先以普通读查询凭证 key；未命中时先 `fence_leader`，再对该凭证 key 施加 `ConflictRangeType::Write` 并提交空屏障事务阻断在途旧事务提交，仅当空屏障提交成功且仍未查到凭证时才允许进入下一轮重试。
- `lessor` 清理 `SUB_RECEIPT` 凭证时必须读取 `SeqTracker::safe_seq()`（当前活跃在途事务的最小序号），禁止提前回收仍在途或未决请求的凭证。

### 2.4 选主与自围栏错误传播

- `campaign_until_leader` / `confirm_leader` / `renew_loop`（[election.rs](../../../kubefoundation-core/src/election.rs)）将 `Error::Timeout` 与 `FdbError::is_retryable()` 视为瞬态错误并退避重试，直至 `self_fence_ms` 耗尽或发现 `epoch`/`owner`/`state` 被抢占，随后调用 `leadership.mark_lost()` 返回 `Error::LeadershipLost`。
- `Backend::wait`（[backend.rs](../../../kubefoundation-core/src/backend.rs)）监听 `leadership.lost` 与四个后台任务句柄；任一后台任务返回 `Err` 或意外 `Ok(())` 均触发 `request_shutdown()` 并向上返回错误促使进程退出。

## 3. 日志责任（现有实践）

- **进程入口**（[main.rs](../../../kubefoundation/src/main.rs)）：唯一配置全局 `tracing_subscriber::fmt().json().with_writer(std::io::stderr).init()`；记录启停里程碑并在失败时向 `stderr` 输出错误后返回 `ExitCode::FAILURE`。
- **核心库**（`kubefoundation-core`）：仅使用 `tracing::warn!` / `tracing::error!` 记录内部异常或隐式转换细节（配置解析失败、选主观察/抢占/续期瞬态错误、schema 版本不匹配）；**不在常规 RPC 错误返回路径重复打日志**，交由上层 gRPC 响应与调用方处理。

## 4. Panic 与 Abort 边界

- **进程级 Abort**：`NetworkAutoStop::drop` 停止 FDB 网络线程失败时由底层绑定 `abort()`（[foundationdb-rust.md](../domain/foundationdb-rust.md) §1.2）。
- **Panic 传播**：`Backend::wait` / `shutdown` 遇到后台 Tokio 任务 panic 时通过 `std::panic::resume_unwind` 显式向上传播（[backend.rs](../../../kubefoundation-core/src/backend.rs#L290)）；所有互斥锁（`SeqTracker`、`Watcher::publish_gate`、`Watcher::sessions`）在 poisoned 时直接 `.expect(...)`。
- **Fail-fast 不变量检查**：
  - 已确认提交的事务在恢复表中缺失凭证或压缩水位时直接 `panic!`（[store.rs](../../../kubefoundation-core/src/store.rs#L288)、[store/compact.rs](../../../kubefoundation-core/src/store/compact.rs#L248)）。
  - 系统时钟早于 Unix epoch 或超过 `i64` 毫秒上限时在 `now_ms()` 中 `expect` 崩溃（[store/lease.rs](../../../kubefoundation-core/src/store/lease.rs#L18-L25)）。

## 5. 持久化损坏规范

- **已确立规范（持久化损坏返回 `Error::DataLoss`）**：
  - 持久化数据损坏（键/值反序列化失败、versionstamp 非法、chunk 缺失或长度不匹配等）**必须**返回 `Error::DataLoss`（通过 `Error::data_loss(context, key)` 构造以脱敏原始 key），禁止对持久化读取损坏路径直接 `panic!`。
