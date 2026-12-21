# 模块接口与依赖边界

## 1. Crate 级边界

1. **Workspace 单向依赖**（[Cargo.toml](../../../Cargo.toml)）：
   - `kubefoundation-proto` 不得依赖工作区其他 crate。
   - `kubefoundation-core` 仅依赖 `kubefoundation-proto` 及第三方基础设施库，不得依赖 `kubefoundation`。
   - `kubefoundation` 仅作为进程装配层，通过 `kubefoundation_core` 公开门面启动与托管服务，不重复实现协议校验或存储逻辑。
2. **最小直接依赖**：各 crate 的 `Cargo.toml` 仅声明源码直接使用的依赖，禁止保留冗余传递依赖。
3. **`kubefoundation-core` 公开门面**（[lib.rs](../../../kubefoundation-core/src/lib.rs)，启用 `#![deny(unreachable_pub)]`）：
   - 全部 17 个内部模块保持私有 `mod`，仅通过 `lib.rs` 显式 `pub use` 暴露最小公开 API：
     - 会话与装配：`AdminProbe`、`Backend`、`ClusterSession`、`shutdown`
     - 配置与错误：`CompactorConfig`、`Config`、`ElectionConfig`、`FdbConfig`、`MvccConfig`、`ServerConfig`、`WatchConfig`、`Error`
     - 指标注册：`register_metric_descriptions`
     - gRPC 服务：`KvService`、`LeaseService`、`MaintenanceService`、`WatchService`
4. **测试隔离边界**：禁止为单元测试扩大公开 API；门面单测、白盒单测、黑盒集成测试与存储契约测试的挂载位置见 [testing.md](./testing.md#1-边界与分层)。

## 2. `kubefoundation-core` 内部依赖方向

外部基础设施库严格收口于对应适配层：
- 仅 `error`、`fdb`、`layout` 允许依赖 `foundationdb`。
- 仅 `service` 允许依赖 `kubefoundation_proto` 与 `tonic`。

各内部模块的允许与禁止依赖边界如下（组件职责见 [architecture.md](../arch/architecture.md#2-kubefoundation-core-模块职责)）：

| 层级 / 模块 | 允许依赖的内部模块（`Error` 全局可用） | 禁止依赖 |
| --- | --- | --- |
| **基础层** `rev`、`util`、`config` | 无（纯值/纯工具/纯配置） | 任何业务或 FDB 模块 |
| `error` | `util`（外加 `foundationdb::FdbError`） | `tonic`、`service`、存储与调度层 |
| `layout` | `rev`（外加 `foundationdb::tuple`） | `fdb`、`command`、异步 I/O 或 `Database`/`Transaction` |
| `command` | `util` | `kubefoundation_proto`、`tonic`、`fdb`、`layout` |
| `commit` | `command` | `metrics`、`fdb`、`mvcc`、`watcher` |
| `metrics` | 仅 `commit::DirtyReason`（标签映射） | `fdb`、`foundationdb`、`mvcc`、`watcher`、`election` |
| **存储引擎层** `fdb` | `config`、`error`、`metrics`、`rev`、`util`（唯一持有 `Database`/`Transaction` 与网络生命周期） | `layout`、`mvcc` 及以上层 |
| `cluster_meta` | `fdb`、`layout`、`rev` | `election`、`mvcc` 及以上层 |
| `election` | `config`、`fdb`、`layout`、`metrics`、`util` | 直接导入 `foundationdb`、`mvcc` 及以上层 |
| `mvcc` | `cluster_meta`、`command`、`commit`、`config`、`election`、`fdb`、`layout`、`metrics`、`rev`、`util` | 直接导入 `foundationdb`、`kubefoundation_proto`、`tonic`、`watcher`、`lessor`、`compactor` |
| **调度层** `lessor` | `metrics`、`mvcc`、`util` | `fdb`、`layout`、`rev`、`compactor`、`watcher` |
| `compactor` | `config`、`metrics`、`mvcc` | `fdb`、`layout`、`rev`、`lessor`、`watcher` |
| `watcher` | `command`、`commit`、`config`、`metrics`、`mvcc`、`util` | `fdb`、`layout`、`rev`、`kubefoundation_proto`、`tonic`、`lessor`、`compactor` |
| **协议与装配层** `service` | `command`、`compactor`、`error`、`lessor`、`metrics`、`mvcc`、`util`、`watcher`（唯一依赖 `kubefoundation_proto` 与 `tonic`） | `fdb`、`layout`、`rev`、`foundationdb` |
| `backend` | 协调装配全部核心模块并向 `kubefoundation` 提供统一门面 | 直接操作 FDB 底层原语或绕过各模块门面 |
