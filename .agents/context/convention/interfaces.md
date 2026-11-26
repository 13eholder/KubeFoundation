# 模块接口与依赖边界

> 来源核验状态：Rust 可见性边界由编译器规则强制；模块间细粒度访问规则主要基于现有代码组织观察（核验日期：2026-11-19）。系统组件职责与数据流见 [architecture.md](../arch/architecture.md)。

## 1. Crate 级边界

### 1.1 已确立规范与编译器约束

1. **Workspace 依赖方向**（[Cargo.toml](../../../Cargo.toml)、[README.md](../../../README.md)）：
   - `kubefoundation-proto` 不得依赖 `kubefoundation-core` 或 `kubefoundation`。
   - `kubefoundation-core` 仅依赖 `kubefoundation-proto` 及第三方基础设施库，不得依赖二进制 crate `kubefoundation`。
   - `kubefoundation` 作为应用装配层，通过 `kubefoundation_core` 公开门面启动与管理服务，不重复实现协议校验或存储逻辑。
2. **`kubefoundation-core` 门面收口**（[lib.rs](../../../kubefoundation-core/src/lib.rs)）：
   - 根模块声明 `#![deny(unreachable_pub)]`。
   - 内部子模块（`apply`、`backend`、`cluster_meta`、`command`、`compactor`、`config`、`election`、`error`、`fdb`、`layout`、`lessor`、`metrics`、`mvcc`、`rev`、`service`、`util`、`watcher`）全部为私有 `mod`，仅通过 `lib.rs` 显式 `pub use` 对外暴露最小接口集：
     - 会话与装配：`AdminProbe`、`Backend`、`ClusterSession`
     - 配置与错误：`CompactorConfig`、`Config`、`ElectionConfig`、`FdbConfig`、`LeaseConfig`、`MvccConfig`、`ServerConfig`、`WatchConfig`、`Error`
     - 指标注册：`register_metric_descriptions`
     - gRPC 服务：`KvService`、`LeaseService`、`MaintenanceService`、`WatchService`
3. **测试隔离边界**（[testing.md](./testing.md)）：
   - `tests/unit/main.rs` 仅保留通过 `kubefoundation_core` 公开门面进行黑盒测试的模块（如 `config.rs`），禁止为单元测试扩大公开 API。
   - 需要访问 `pub(crate)` 或模块私有项的纯逻辑单元测试（`tests/unit/error.rs`、`tests/unit/range.rs`、`tests/unit/service.rs`）通过 `#[cfg(test)] #[path = "..."]` 挂载在所属模块（`service.rs`、`mvcc.rs`）下；需要独立 `#[cfg(test)]` 辅助入口时须写在独立的 `#[cfg(test)] impl ...` 块中。
   - 需要访问 `Mvcc`、`Lessor`、`Applier`、`Layout`、`RevisionCodec` 等内部项的集成测试，统一挂载在 `mvcc.rs` 的 `#[cfg(all(test, feature = "fdb-tests"))] #[path = "../tests/integrate/fdb.rs"] mod fdb_tests;` 下。
4. **最小直接依赖原则（已确立规范）**：
   - 各 crate 的 `Cargo.toml` 仅保留自身源码直接使用的依赖；不直接使用的依赖必须清理，禁止保留冗余传递声明。

## 2. `kubefoundation-core` 内部模块访问边界（现有实践）

| 模块 | 访问范围与允许的依赖方向 |
|---|---|
| `rev` | 纯值类型与算术转换（`CommitVersion`、`RevisionCodec`），不依赖 `fdb`、`mvcc`、`service` 或 Tokio |
| `util` | 无业务状态纯工具（`continue_key`、`fnv1a32`、`fnv1a64`、`now_ms`、`wait_flag`、`sleep_or_stop`、`run_until_stop`），供各层共用 |
| `error` | 定义领域错误 `Error`、FDB 错误转换与错误码判定（`FdbError`）及 key 摘要脱敏；不依赖 `tonic::Status` |
| `layout` | 只依赖 `rev`、`util`、`Error`、`bytes`、`serde`、`bincode` 与 `foundationdb::tuple::{Subspace, Versionstamp}`；不持有 `Database`/`Transaction`，不执行异步 I/O |
| `command` | 仅定义 `service`、`apply` 与 `mvcc`/`watcher` 之间的纯内部领域 DTO（`KeyValue`、`Event`、`EventType`、`RangeQuery`、`CasTxn`、`ChangePage`、`ChangePageLimit`、`WatchCreate`、`WatchFilter`、`KeySpan` 等）及事件字节估算常量与辅助，不依赖 `kubefoundation-proto` |
| `metrics` | 集中定义 Prometheus 指标名、固定基数标签枚举（含 `TxOp`、`ReclaimOutcome`、`ReapOutcome`）、`describe_*!` 注册与上报辅助；不直接导入 `foundationdb` |
| `fdb` | 唯一封装 `foundationdb` 网络启动、`Database` 持有、`Tx` / `TxGuard` / `WriteTx`（`step` + `StepOutcome`）/ `TxBudget` / `WritePolicy` / `TxCounters` 事务观测、5s 单点整体预算与重试、客户端健康/忙碌度采样并重导出查询选项 |
| `cluster_meta` | 依赖 `fdb`、`layout`、`rev`、`metrics`、`Error`，负责 `Base` / `Schema` / `CompactRevision` 引导，并封装共享的 `ClusterDb`（`db`、`layout`、`codec`） |
| `election` | 依赖 `fdb`、`layout`、`metrics`、`config`、`util`、`Error`（不直接导入 `foundationdb`）；内部包含 `fence`（`LeaderFence` 单一围栏事实源）、`campaign`（`WriteTx::step` + `StepOutcome::CommitUnknown` -> 固定 5s `resolve_campaign`）、`observe`、`renew` 与 `renewer` 后台续期循环；不依赖 `mvcc` 及以上层 |
| `mvcc` | 纯存储层；依赖 `cluster_meta`、`election::LeaderFence`、`fdb`、`layout`、`metrics`、`rev`、`command`、`config::MvccConfig`、`util`、`Error`（不依赖 `LeaseConfig`、`WatchConfig`、`watcher`、`apply`、`foundationdb` 或 `kubefoundation-proto`）；包含 `write`（`WriteSpec` 统一写管线与 `MvccTxn`）、`kv`、`range`、`value`、`counter`、`lease`（含 `load_all_leases` 与参数化 `revoke_page`）、`change`、`commit_status`、`compact` 与 `status`（`StorageStatus`），通过中立 `command::{ChangePage, ChangePageLimit}` 与只读缺失值接口向 `watcher` 暴露历史回读 |
| `lessor` | 租约领域层；仅依赖 `mvcc` 公开门面、`metrics`、`config`、`util`、`Error`（禁止直接访问 `fdb`、`layout`、`compactor` 或 `watcher`）；管理 `LeaseTable`、`reaper` 与 `reconcile` |
| `compactor` | 物理回收调度层；仅依赖 `mvcc` 公开门面、`metrics`、`config`、`Error`（禁止直接访问 `fdb`、`layout`、`rev`、`lessor` 或 `watcher`） |
| `watcher` | Watch 调度与广播层；仅依赖 `mvcc` 公开门面、`command`、`metrics`、`config`、`Error`（禁止直接访问 `fdb`、`layout`、`kubefoundation-proto`、`tonic`、`lessor` 或 `compactor`，且不依赖 `RevisionCodec`）；内部划分为 `gate`（`PublishGate`）、`registry`（`SessionRegistry`）、`cache`（独占 `ValueCache`）、`session`、`sync`、`forward` 与 `publisher`（串行 `publish_loop` + 并发 `snapshot_loop`） |
| `apply` | 应用编排层；仅依赖 `mvcc`、`lessor`、`compactor`、`command`、`Error`（禁止直接访问 `fdb`、`layout` 或 `watcher`）；对外提供 `range`、`txn`（直接调用 `mvcc.cas_txn` 并在 FDB 提交完成后立即返回）、`grant` 与 `compact` 统一入口 |
| `service` | gRPC 协议适配层，向 `kubefoundation` 暴露四个 `pub` Service 结构体：`KvService` 与 `LeaseService` 仅持有 `Arc<Applier>`，`WatchService` 仅持有 `Arc<Watcher>`，`MaintenanceService` 仅持有 `mvcc::StorageStatus`；禁止直接调用 `mvcc` 读写接口、`lessor`、`fdb`、`layout` 或 `rev` |
| `backend` | 唯一协调启动 `Fdb`、`cluster_meta`（`ClusterDb`）、`election`、`Mvcc`、`Lessor`、`Watcher`、`Applier` 与 `TaskGroup` 后台任务（`publisher`、`reaper`、`reconcile`、`compactor`、`renewer`）的装配模块 |
