# FoundationDB Rust 客户端指南（foundationdb 0.11.0）

本文记录在 Rust 异步工程中使用 `foundationdb 0.11.0`（开启 `fdb-7_3` 与 `embedded-fdb-include`）时的绑定机制、所有权模型、并发安全与常见陷阱。关于 FoundationDB 内核事务与协议语义，见 [foundationdb.md](./foundationdb.md)。

## 1. API 版本与网络生命周期

### 1.1 全局单次初始化

- `FdbApiBuilder::build()` 底层调用 `fdb_select_api_version_impl`，由全局原子标记 `VERSION_SELECTED` 保护，**同一进程内最多调用一次**，重复调用直接 panic。
- `embedded-fdb-include` 仅在编译期嵌入 FDB C 头文件；运行时仍动态链接宿主机安装的 `libfdb_c`，若本地动态库版本低于请求的 `FDB_API_VERSION` 会返回 `2203`（`api_version_not_supported`）。

### 1.2 `NetworkAutoStop` 与进程约束

- `NetworkBuilder::boot()`（`unsafe`）启动专用 OS 线程运行 `fdb_run_network()` 事件循环，并返回 `NetworkAutoStop` 守卫。
- **网络循环一旦停止，同一进程内不能再次启动**。不应把启动入口封装成可反复关闭重建的连接池工厂。
- `NetworkAutoStop::drop()` 会调用 `fdb_stop_network()` 并 `join` 网络线程；若停止失败会打印错误并直接 `std::process::abort()`。
- **退出顺序约束**：FDB 网络线程不属于 Tokio runtime，`NetworkBuilder::boot()` 的 `unsafe` 契约要求在进程退出析构 `libfdb_c` C++ 静态对象之前停止并 `join` 网络线程，且停止前所有在途 `FdbFuture`（含零拷贝持有的 `FdbSlice`）、`Transaction` 与 `Database` 必须已释放。掌控 `main` 生命周期的进程应在销毁 Tokio runtime 并释放全部 FDB 句柄后显式调用 `shutdown()` 停网；对于由测试框架托管入口的二进制，由进程级 `atexit` 兜底在独立 OS 线程上完成停网（避免使用退出主线程已销毁的 TLS）。

## 2. `Database`、`Transaction` 所有权与生命周期

### 2.1 `Database` 不实现 `Clone`

- `Database` 包装原生 `NonNull<FDBDatabase>`，实现了 `Send + Sync`，但**未实现 `Clone`**；在多个异步任务间共享连接时需包装为 `Arc<Database>`。

### 2.2 `Transaction` 消费模型

`foundationdb 0.11.0` 通过 Rust 所有权防止事务对象在提交或报错后被误用：

| 方法 | 所有权变化 | 返回与后续处理 |
|---|---|---|
| `db.create_trx()` | 返回新 `Transaction` | 读写均借用 `&self`，可同一事务并发发起多个未来操作（如 `futures::try_join!`） |
| `tx.commit()` | 消费 `self` | 成功返回 `TransactionCommitted`；失败返回 `TransactionCommitError` |
| `TransactionCommitted::reset()` | 消费 `self` | 重置为初始空事务并返还 `Transaction`；**不撤销已提交数据** |
| `TransactionCommitted::committed_version()` | 借用 `&self` | 获取提交版本；仅在未调用 `.reset()` 前有效（只读或优化成只读事务返回 `-1`） |
| `TransactionCommitError::on_error()` | 消费 `self` | 异步退避并重置，成功返还重置后的 `Transaction`（无须再调 `reset()`） |
| `TransactionCommitError::conflicting_keys()` | 借用 `&self` | 读取冲突 key 范围（须配合 `ReportConflictingKeys` 选项，且必须在 `on_error()` 重置前调用） |
| `tx.on_error(err)` | 消费 `self` | 处理非 `commit` 阶段的错误（如 `get` / `get_range` / `get_read_version` 失败），异步退避并返还重置后的 `Transaction` |
| `tx.cancel()` | 消费 `self` | 取消在途操作并返还 `TransactionCancelled` |

注意事项：
- **`on_error()` 与原生退避**：不要在每次重试时直接丢弃 `Transaction` 并 `create_trx()` 重建，否则会丢失 C 客户端累积的重试退避状态；同样不要在调用 `on_error()` 后额外再调 `reset()`。
- **持久事务选项**：自 FDB API 610 起，`on_error()` 重置事务不会清除先前设置的 timeout / retry_limit 等选项，无须在重试循环每轮重复设置。
- **只读事务与 Watch**：普通只读事务直接丢弃即可，无需 `commit()`；但**调用过 `tx.watch(key)` 的事务（即使没有写操作）必须显式 `commit().await`** 才能激活监听，否则事务被丢弃时会使 watch 以 `transaction_cancelled` 失败。

## 3. `FdbFuture`、内存所有权与 `Send`/`Sync` 陷阱

### 3.1 Future 与唤醒机制

- `FdbFuture<T>` 持有 `FdbFutureHandle(NonNull<FDBFuture>)`，通过 `AtomicWaker` 注册 `fdb_future_set_callback` 桥接 C 网络线程与 Tokio 任务。
- `FdbFutureHandle::drop()` 调用 `fdb_future_destroy`，内部自动取消未决 C future。**注意**：对已发出 `commit()` 的事务取消或丢弃 future，仅终止客户端等待，无法回滚服务端可能已发生的提交。

### 3.2 `FdbSlice`、`FdbValues` 与 `FdbKeyValue`

- `FdbSlice`（`get` / `get_key` / `get_versionstamp` 返回）和 `FdbValues`（`get_range` 返回）均持有底层 `FdbFutureHandle` 并实现了 `Send + Sync`。
- 它们的切片借用（`&[u8]`、`&FdbKeyValue`）直接指向 C `FDBFuture` 分配的原生内存，**生命周期严格绑定于所属 `FdbSlice` / `FdbValues` 实例**。
- **`&FdbKeyValue` 跨 `.await` 问题**：虽然 `FdbValues` 本身是 `Send + Sync`，但 `FdbKeyValue` 为 `#[repr(C, packed)]` 包装原生指针。在 async block 中若将 `&FdbKeyValue` 借用跨 `.await` 持有，容易触发 future 非 `Send` 或生命周期借用约束问题：
  - 推荐做法一：在一页 `FdbValues` 返回后、进入后续 `.await` 之前，先把需要的 key/value 解码或切片拷贝为 owned 类型（如 `Bytes` / 结构体）。
  - 推荐做法二：使用 `FdbValues::into_iter()` 生成 `FdbValue`（内部持有 `Arc<FdbFutureHandle>`，已实现 `Send`），但要注意未释放的 `FdbValue` 会阻止整批 `FDBFuture` 内存释放。
- **零拷贝**：对于单段完整 `FdbSlice`，可使用 `Bytes::from_owner(slice)` 将其直接转为 owned `Bytes`，在不深拷贝 payload 的前提下由 `Bytes` 持有底层 `FdbFutureHandle` 直至引用计数归零。

## 4. 关键方法使用约定

### 4.1 `FdbError` 分类

- `FdbError` 封装 `i32` 错误码，提供三个直接调用 `fdb_error_predicate` 的方法：
  - `is_maybe_committed()`
  - `is_retryable()`
  - `is_retryable_not_committed()`
- 注意 `TransactionCommitError` 实现了 `Deref<Target = FdbError>`，可直接调用这三个 predicate；`From<TransactionCommitError> for FdbError` 可取出内部错误码。

### 4.2 `get_versionstamp()`

- 必须在 `tx.commit()` **之前**调用 `let vs = tx.get_versionstamp();` 取得 future，**在 `tx.commit().await` 返回 `Ok(committed)` 之后**才可 `vs.await` 读取 10 字节 `FdbSlice`。
- 提前 `await` 会挂起直至事务提交或失败；若提交未发生任何写操作（或优化为只读），`vs.await` 将返回错误。
- **重要边界**：若 `commit()` 成功但 `vs.await` 失败，不代表提交失败，不得重做业务写入；对于 `AtMostOnce` 外部请求直接返回未知超时错误，仅在内部状态机具备明确幂等屏障键时查回提交结果。

### 4.3 `get_range` 与 `RangeOption`

- `tx.get_range(&opt, iteration, snapshot)` **只返回单个批次** `FdbValues`，不是全范围结果；须检查 `values.more()` 并配合 `RangeOption::next_range(&values)` 或手动构造排他续扫起点（如 `last_key + 0x00`）翻页。
- 以 `StreamingMode::Iterator` 手动翻页时，`iteration` 应从 `1` 开始随翻页递增；也可直接使用 `tx.get_ranges(opt, snapshot)` 或 `tx.get_ranges_keyvalues(opt, snapshot)` 流式接口。

### 4.4 `watch(key)`

- `tx.watch(key)` 返回 `impl Future<Output = FdbResult<()>> + Send + Sync + Unpin + use<>`，watch 生命周期独立于 `Transaction` 对象（可活过事务本身），丢弃该 future 即取消监听。
- 对于不改数据的监听场景，也必须在同一事务调用 `tx.watch(key)` 后执行 `tx.commit().await`，否则该 watch future 不会监听后续其他事务的修改。

### 4.5 `atomic_op` 与 `add_conflict_range`

- `tx.atomic_op(key, param, MutationType)` 同步入队：
  - `MutationType::Add`：要求 `param` 为小端定长整数（常用 8 字节 `i64`/`u64` LE）。
  - `MutationType::SetVersionstampedKey` / `SetVersionstampedValue`：要求 `key` 或 `param` 末尾附带 4 字节 `u32` 小端偏移（`Tuple::pack_with_versionstamp` 会自动计算并附带该 4 字节尾部；手写 value 时需自行追加 4 字节偏移）。
- `tx.add_conflict_range(begin, end, ConflictRangeType)` 返回 `FdbResult<()>`（注意 `begin <= end` 等参数校验错误会直接返回 `Err`）。

### 4.6 Tuple 子空间与 Versionstamp 工具

- `foundationdb::tuple::{Subspace, Versionstamp}`：
  - `Subspace::from(...)` 与 `.subspace(&(...))` 构造层级前缀；`.range()` 返回该前缀对应的 `(begin, end)` 半开区间边界。
  - `Versionstamp::incomplete(user_version)` 用于 `pack_with_versionstamp(...)` 生成带未填充占位与 4 字节偏移尾部的 mutation key；`Versionstamp::complete(vs10, user_version)` 用于构造查询或精确匹配 key。
  - `unpack::<T>(key)` 解码时应严格校验解包结果与 `user_version`，防止损坏数据被静默误读。

## 5. 参考来源

1. [foundationdb 0.11.0 源码（api.rs / future.rs / transaction.rs / error.rs / database.rs）](https://docs.rs/crate/foundationdb/0.11.0/source/src/)
2. [foundationdb 0.11.0 Transaction 文档](https://docs.rs/foundationdb/0.11.0/foundationdb/struct.Transaction.html)
3. [foundationdb 0.11.0 FdbError 文档](https://docs.rs/foundationdb/0.11.0/foundationdb/struct.FdbError.html)
