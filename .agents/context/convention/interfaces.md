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
   - 内部子模块（`backend`、`command`、`compactor`、`config`、`election`、`error`、`fdb`、`layout`、`lessor`、`rev`、`service`、`store`、`watcher`）全部为私有 `mod`，仅通过 `lib.rs` 显式 `pub use` 对外暴露最小接口集：
     - 会话与装配：`Backend`、`ClusterSession`
     - 配置与错误：`Config`、`ElectionConfig`、`Error`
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
| `layout` | 只依赖 `rev`、`Error`、`bytes`、`serde`、`bincode` 与 `foundationdb::tuple::{Subspace, Versionstamp}`；不持有 `Database`/`Transaction`，不执行异步 I/O |
| `command` | 仅定义 `service` 与 `store`/`watcher` 之间的 DTO 与 `kubefoundation-proto` 类型别名 |
| `fdb` | 封装 `foundationdb` 网络启动、`Database` 持有与 `Fdb::read` 重试封装；不包含业务逻辑 |
| `election` | 依赖 `fdb`、`layout`、`config`、`Error`；向 `backend` 与 `store`（仅 `fence_leader` / `step_down` / 测试 `bootstrap`）提供协调原语 |
| `store` | 核心执行层；依赖 `fdb`、`layout`、`rev`、`command`、`election`、`Error`；向 `service`、`watcher`、`lessor`、`compactor`、`backend` 提供 `pub(crate)` 能力 |
| `watcher` | 依赖 `store`、`command`、`Error`、`tonic::Status`；向 `service/watch` 与 `backend` 提供 `Watcher` 与 `Session` |
| `lessor` / `compactor` | 后台驱动循环，仅通过 `Arc<Store>` 与 `watch::Receiver<bool>` 工作 |
| `service` | gRPC 协议适配层，向 `kubefoundation` 暴露四个 `pub` Service 结构体，内部调用 `Store` 或 `Watcher` |
| `backend` | 唯一协调启动 `Fdb`、`election`、`Store`、`Watcher`、`lessor`、`compactor` 的装配模块 |

## 3. 待确认项

- **待确认**：[service/kv.rs](../../../kubefoundation-core/src/service/kv.rs) 第 18 行直接导入了 `crate::layout::continue_key` 构造单键查询上界；若希望严格禁止 `service` 层直接依赖 `layout` 细节，需确认 `continue_key` 是否应下沉到 `command` 或 `store`。
