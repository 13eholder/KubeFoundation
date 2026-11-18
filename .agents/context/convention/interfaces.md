# 模块接口与依赖边界

> 来源核验状态：Rust 可见性边界由编译器规则强制；模块间细粒度访问规则主要基于现有代码组织观察（核验日期：2026-11-17）。系统组件职责与数据流见 [architecture.md](../arch/architecture.md)。

## 1. Crate 级边界

### 1.1 已确立规范与编译器约束

1. **Workspace 依赖方向**（[Cargo.toml](../../../Cargo.toml)、[README.md](../../../README.md)）：
   - `kubefoundation-proto` 不得依赖 `kubefoundation-core` 或 `kubefoundation`。
   - `kubefoundation-core` 仅依赖 `kubefoundation-proto` 及第三方基础设施库，不得依赖二进制 crate `kubefoundation`。
   - `kubefoundation` 作为应用装配层，通过 `kubefoundation_core` 公开门面启动与管理服务，不重复实现协议校验或存储逻辑。
2. **`kubefoundation-core` 门面收口**（[lib.rs](../../../kubefoundation-core/src/lib.rs)）：
   - 根模块声明 `#![deny(unreachable_pub)]`。
   - 内部子模块（`backend`、`cluster_meta`、`command`、`config`、`election`、`error`、`fdb`、`fence`、`layout`、`metrics`、`rev`、`service`、`store`、`util`、`watcher`）全部为私有 `mod`，仅通过 `lib.rs` 显式 `pub use` 对外暴露最小接口集：
     - 会话与装配：`Backend`、`ClusterSession`、`AdminProbe`
     - 配置与错误：`Config`、`FdbConfig`、`ElectionConfig`、`StoreConfig`、`WatchConfig`、`ServerConfig`、`Error`
     - 指标注册：`register_metric_descriptions`
     - gRPC 服务与校验：`KvService`、`LeaseService`、`MaintenanceService`、`WatchService`、`to_cas`、`to_query`
     - 查询/事务边界类型与快路径判定：`CasTxn`、`Compare`、`Mutation`、`RangeQuery`、`fast_path_counter`
3. **测试隔离边界**（[testing.md](./testing.md)）：
   - `tests/unit/` 仅允许通过 `kubefoundation_core` 公开门面进行黑盒测试，禁止为单元测试扩大公开 API。
   - 需要访问 `Store::bootstrap`、`Layout`、`RevisionCodec` 等 `pub(crate)` 内部项的集成测试，统一挂载在 `store.rs` 的 `#[cfg(all(test, feature = "fdb-tests"))] #[path = "../tests/integrate/fdb.rs"] mod fdb_tests;` 下。
4. **最小直接依赖原则（已确立规范）**：
   - 各 crate 的 `Cargo.toml` 仅保留自身源码直接使用的依赖；不直接使用的依赖必须清理，禁止保留冗余传递声明。

## 2. `kubefoundation-core` 内部模块访问边界（现有实践）

| 模块 | 访问范围与允许的依赖方向 |
|---|---|
| `rev` | 纯值类型与算术转换（`CommitVersion`、`RevisionCodec`），不依赖 `fdb`、`store`、`service` 或 Tokio |
| `util` | 无业务状态纯工具（`continue_key`、`fnv1a32`、`wait_flag`、`sleep_or_stop`），供各层共用 |
| `layout` | 只依赖 `rev`、`util`、`Error`、`bytes`、`serde`、`bincode` 与 `foundationdb::tuple::{Subspace, Versionstamp}`；不持有 `Database`/`Transaction`，不执行异步 I/O |
| `command` | 仅定义 `service` 与 `store`/`watcher` 之间的 DTO、`kubefoundation-proto` 类型别名与 Watch 匹配/字节估算辅助 |
| `metrics` | 集中定义 Prometheus 指标名、固定基数标签枚举、`describe_*!` 注册与上报辅助 |
| `fdb` | 唯一封装 `foundationdb` 网络启动、`Database` 持有、`Tx` / `WriteTx` / `CommitWitness` 事务观测与重试、客户端健康/忙碌度采样并重导出查询选项 |
| `cluster_meta` | 依赖 `fdb`、`layout`、`metrics`、`Error`，负责 `Base` / `Schema` / `CompactRevision` 引导 |
| `fence` | 依赖 `fdb`、`layout`、`metrics`、`Error`，提供 `LeaderFence` 作为单一身份与围栏事实源 |
| `election` | 依赖 `fdb`、`fence`、`layout`、`metrics`、`config`、`util`、`Error`（不直接导入 `foundationdb`）；包含 `renewer` 后台续期循环 |
| `store` | 核心执行层；依赖 `fdb`、`fence`、`layout`、`metrics`、`rev`、`command`、`util`、`Error`（不直接导入 `foundationdb` 或 `election`）；包含 `lessor` 与 `compactor` 后台循环 |
| `watcher` | 依赖 `store`、`command`、`Error`、`tonic::Status`；包含 `tailer` 后台尾随循环，向 `service/watch` 与 `backend` 提供 `Watcher`、`Session` 与 `run_tailer` |
| `service` | gRPC 协议适配层，向 `kubefoundation` 暴露四个 `pub` Service 结构体，内部持有 `HeaderCtx` 并调用 `Store` / `storage_status`、`Watcher`、`command` 与 `util::continue_key`；禁止直接依赖 `layout`（`MaintenanceService` 仅通过 `backend` 注入构造） |
| `backend` | 唯一协调启动 `Fdb`、`cluster_meta`、`election`、`Store`、`Watcher` 与 `TaskGroup` 后台任务的装配模块 |
