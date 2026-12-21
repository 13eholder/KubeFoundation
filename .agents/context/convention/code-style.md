# 编程、命名与工程规范

## 1. 版权头与文档注释

- 开源文档与源码注释规则（含日常触发护栏、三层英文注释规范与反面清单）见 [docs-and-comments.md](./docs-and-comments.md)。
- 全部 `.rs` 源码与测试文件必须包含 [licenserc.toml](../../../licenserc.toml) 定义的 Apache-2.0 SPDX 版权头；新增 `.rs` 文件使用 `hawkeye format` 自动补齐，提交前通过 `hawkeye check` 校验，不手工编写版权头。

## 2. 工具链、格式化与静态检查

- **工具链**（[rust-toolchain.toml](../../../rust-toolchain.toml)）：`channel = "1.96.1"`，`profile = "minimal"`，组件 `["rustfmt", "clippy"]`。
- **Edition 与解析器**（[Cargo.toml](../../../Cargo.toml)）：Workspace 统一 `edition = "2024"`、`resolver = "3"`。
- **格式化**：提交前必须执行标准 `cargo fmt --all`。
- **静态检查与可见性**：
  - 提交前必须通过默认配置与 `--features fdb-tests` 两套 `cargo clippy`（命令见 [testing.md](./testing.md#4-提交前门控与执行命令)）。
  - `kubefoundation-core` 根模块启用 `#![deny(unreachable_pub)]`，禁止向未重导出的内部模块暴露 `pub` 项。
  - 禁止在生产逻辑中添加 `#[cfg(test)]` 测试分支、埋点或注入钩子。
  - 优先用结构体收口参数，避免不必要的 `#[allow(clippy::too_many_arguments)]`。

## 3. 并发、编码与 FDB 资源约束

- **模块文件组织**：采用 Rust 2018+ 扁平风格（如 `layout.rs` + `layout/value.rs`、`mvcc.rs` + `mvcc/write.rs`），不使用 `mod.rs`。
- **锁与异步任务**：
  - 共享内存状态（如 `CommitTracker`、`Watcher`）使用同步锁（`std::sync::Mutex` / `RwLock`），临界区只做内存操作且绝不跨 `.await`。
  - 后台取消与通知优先使用 `tokio::sync::watch` 与 `tokio::sync::Notify`；持有独立 `JoinHandle` / `AbortHandle` 的类型需在 `Drop` 中兜底取消并提供显式异步 `shutdown`。
- **零拷贝与定长编解码**：Proto 层 `bytes` 字段在 [build.rs](../../../kubefoundation-proto/build.rs) 中映射为 `bytes::Bytes`；FDB 持久化结构使用定长整型 `bincode::config::standard().with_fixed_int_encoding()`。
- **FDB 客户端资源约束**（详见 [foundationdb-rust.md](../domain/foundationdb-rust.md)）：
  - 同一进程内 `foundationdb::boot()` 只调用一次，`NetworkAutoStop` 托管于进程级单例。
  - 遵循 `Transaction` 所有权消费模型（`commit` / `on_error` / `reset`），不在重试循环内丢弃重建事务。
  - 不将 `&FdbKeyValue` 借用跨 `.await` 持有；单段完整 `FdbSlice` 优先使用 `Bytes::from_owner` 零拷贝转换。

## 4. 命名约定

| 实体 | 命名模式 | 示例 |
| --- | --- | --- |
| Crate 目录与包名 | `kebab-case`，`kubefoundation` 前缀 | `kubefoundation-proto`、`kubefoundation-core`、`kubefoundation` |
| 库目标名与模块文件 | `snake_case`（不用 `mod.rs`） | `kubefoundation_core`、`mvcc/compact.rs`、`layout/lease.rs` |
| 领域与服务类型 | `PascalCase` 简洁名词 | `ClusterSession`、`Backend`、`RangeQuery`、`CasTxn`、`KvService` |
| 持久化记录类型 | `PascalCase` + `Record` / `Header` | `LatestRecord`、`ChangeRecord`、`LeaseRecord`、`ValueHeader` |
| Layout 键操作 | `pack_<目标>_key` / `unpack_<目标>_key` / `<目标>_range` | `pack_latest_key`、`pack_value_versionstamped_key`、`change_commit_range` |
| 编解码方法 | `encode` / `encode_versionstamped` / `decode` | `LatestRecord::encode`、`LeaderEpochRecord::decode` |
| 协议转换与事务准备 | `to_<目标模型>` / `prepare_<动作>` | `to_query`、`to_cas`、`prepare_cas`、`prepare_compact` |
| 常量 | `SCREAMING_SNAKE_CASE` | `MAX_ATTEMPTS`、`CHUNK_SIZE`、`SCHEMA_VERSION`、`SUB_*` |
| 测试文件与函数 | 按分层组织，函数名 `test_<场景>[_<行为>]` | 见 [testing.md](./testing.md#2-命名规范) |
