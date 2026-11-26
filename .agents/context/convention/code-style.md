# 编程规范与工程风格

> 来源核验状态：基于 `AGENTS.md`、`rust-toolchain.toml`、`rustfmt.toml`、`Cargo.toml` 及各 crate 源码核验（核验日期：2026-11-17）。

## 1. 已确立规范

### 1.1 注释与文档禁令

- **强制规则**（[AGENTS.md](../../../AGENTS.md)）：不允许 AGENT 新增注释或文档，除非用户主动要求。
- 包括测试代码在内的全部新增/修改代码同受约束（[testing.md](./testing.md)）。

### 1.2 工具链与语言版本

- **Rust 工具链**（[rust-toolchain.toml](../../../rust-toolchain.toml)）：`channel = "1.96.1"`，`profile = "minimal"`，安装组件 `["rustfmt", "clippy"]`。
- **Edition 与解析器**（[Cargo.toml](../../../Cargo.toml)）：Workspace 统一 `edition = "2024"`、`resolver = "3"`。

### 1.3 格式化规则（[rustfmt.toml](../../../rustfmt.toml)）

提交前**必须**使用 nightly rustfmt 格式化（`cargo +nightly fmt`），[rustfmt.toml](../../../rustfmt.toml) 中含多项 nightly 选项：

- `tab_spaces = 4`，`comment_width = 120`，`wrap_comments = true`
- `imports_granularity = "Module"`，`group_imports = "StdExternalCrate"`，`reorder_imports = true`
- `reorder_impl_items = true`
- `format_code_in_doc_comments = true`，`format_macro_bodies = true`，`format_macro_matchers = true`，`normalize_comments = true`，`normalize_doc_attributes = true`

### 1.4 静态检查与可见性

- 合入前必须通过普通配置与 `--features fdb-tests` 两套 `cargo clippy`（[testing.md](./testing.md)）。
- `kubefoundation-core` 根模块启用 `#![deny(unreachable_pub)]`（[kubefoundation-core/src/lib.rs](../../../kubefoundation-core/src/lib.rs)），禁止向未重导出的内部模块暴露 `pub` 项。
- 禁止在生产逻辑中添加 `#[cfg(test)]` 测试分支、埋点或注入钩子（[testing.md](./testing.md)）。

### 1.5 FoundationDB 客户端所有权与资源约束

具体规则见 [foundationdb-rust.md](../domain/foundationdb-rust.md)，核心包括：

- 同一进程内 `foundationdb::boot()` 只调用一次；通过 `Arc<NetworkAutoStop>` 随 `Database` 存活，释放前确保在途 `FdbFuture` / `Transaction` / `Database` 已销毁。
- 利用 `Transaction` 所有权消费模型（`commit` / `on_error` / `reset`），不在重试循环中丢弃事务重建。
- 避免将 `&FdbKeyValue` 借用跨 `.await` 持有；单块完整 `FdbSlice` 优先使用 `Bytes::from_owner` 零拷贝转换。

## 2. 现有实践（源码观察，非强制规则）

- **模块文件组织**：采用 Rust 2018+ 扁平风格（如 `layout.rs` + `layout/value.rs`、`mvcc.rs` + `mvcc/write.rs`），不使用 `mod.rs`。
- **异步与锁使用**：
  - 使用 Tokio 多线程运行时；阻塞网络 I/O 之外的共享内存状态（`CommitStatus`、`PublishGate`、`SessionRegistry`）使用 `std::sync::Mutex`，持有锁的临界区仅做内存操作并在 `.await` 前显式释放（如 [mvcc/commit_status.rs](../../../kubefoundation-core/src/mvcc/commit_status.rs)、[watcher/gate.rs](../../../kubefoundation-core/src/watcher/gate.rs)、[watcher/registry.rs](../../../kubefoundation-core/src/watcher/registry.rs)）。
  - 后台任务取消与状态传播优先使用 `tokio::sync::watch` 与 `tokio::sync::Notify`；拥有独立 `JoinHandle` / `AbortHandle` 的组件（`Backend`、`Session`、`Server` 测试辅助）通过 `Drop` 兜底 `abort` 并提供显式异步 `shutdown` 方法。
- **零拷贝编码**：Proto 层的 `bytes` 字段在 [build.rs](../../../kubefoundation-proto/build.rs) 中配置为 `.bytes(".etcdserverpb")` / `.mvccpb` / `.authpb` 以使用 `bytes::Bytes`；FDB 持久化结构使用定长整型 `bincode::config::standard().with_fixed_int_encoding()`。
- **最小 `#[allow]`**：源码中未使用 `#[allow(...)]`（`election.rs` 中仅测试复用的 `try_campaign` 重导出使用 `#[cfg(all(test, feature = "fdb-tests"))]` 门控）。


