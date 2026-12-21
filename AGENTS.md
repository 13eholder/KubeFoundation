## 项目定位

- 唯一上层应用：Kubernetes v1.35.5；协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准。
- 当前阶段：架构与核心实现已验证，处于性能优化、稳定性提升与工程完备度提升阶段；只允许局部重构，禁止大改架构。
- 约束边界：不做注入测试与冒烟测试；当前无存量 FDB 持久化数据，不追求跨版本数据兼容。

## 项目规范

- 未经用户主动要求，不新增开源文档或代码注释；修改已有注释覆盖的逻辑时须同步更新或删除相邻注释，详见[开源文档与源码注释规范](.agents/context/convention/docs-and-comments.md)。
- 持久化数据的正确性由 FoundationDB 保证。只校验实际读取的数据，不为探测底层损坏额外读取。并发控制、版本匹配、MVCC 和 etcd 协议所需的检查必须保留，详见[存储校验边界](.agents/context/convention/error-handling.md#4-存储校验边界)。

## 代码导航

| 读取条件 | 链接 |
| --- | --- |
| 了解系统整体架构、crate/模块职责或核心数据流时 | [系统架构与核心数据流](.agents/context/arch/architecture.md) |
| 了解 etcd v3.6.5 API 子集裁减、Revision 映射、FDB 子空间 Schema 或配置分段时 | [协议子集、数据布局与配置基线](.agents/context/arch/overview.md) |
| 编写/重构代码、命名实体或确认工具链/格式化/并发与资源规范时 | [编程、命名与工程规范](.agents/context/convention/code-style.md) |
| 编写/翻译开源文档（`README*`、`docs/`）或增删/审查源码注释时 | [开源文档与源码注释规范](.agents/context/convention/docs-and-comments.md) |
| 修改跨 crate / 跨模块调用或调整公开门面边界时 | [模块接口与依赖边界](.agents/context/convention/interfaces.md) |
| 新增或修改错误类型、状态映射、FDB 重试、未知提交恢复或存储校验逻辑时 | [错误处理、重试与校验边界](.agents/context/convention/error-handling.md) |
| 新增/修改测试、执行提交前门控或 **Gemini/AGY 环境运行 FDB 测试前必读** | [测试规范与环境说明](.agents/context/convention/testing.md) |
| 提交代码、撰写 commit message 或操作分支时 | [Git 提交与分支约定](.agents/context/convention/git-conventions.md) |
| 新增、更新或重构 `AGENTS.md` 或 `.agents/context/` 上下文文档时 | [上下文文档编写与维护规范](.agents/context/convention/context-docs.md) |
| 涉及 FoundationDB 事务模型、冲突范围、未知提交协议或原语语义时 | [FoundationDB 领域知识](.agents/context/domain/foundationdb.md) |
| 涉及 `foundationdb` Rust 客户端绑定、所有权、Future 或网络生命周期时 | [FoundationDB Rust 客户端指南](.agents/context/domain/foundationdb-rust.md) |
| 涉及 etcd v3.6.5 gRPC 协议语义、Watch 顺序/水位、Lease 或 `client/v3` 行为时 | [etcd v3.6.5 协议与客户端领域知识](.agents/context/domain/etcd.md) |
| 涉及 Kubernetes v1.35.5 `etcd3` 存储层调用模式、`cacher`/Bookmark、分页或 Lease 复用契约时 | [Kubernetes v1.35.5 存储层领域知识](.agents/context/domain/kubernetes.md) |

## 维护约定

- 修改上下文文档前必须遵循[上下文文档编写与维护规范](.agents/context/convention/context-docs.md)（只写稳定契约、单一事实源、就地改写防叠补丁、修改后校验全部路径与锚点）。
