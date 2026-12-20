## 项目定位

- 唯一上层应用：Kubernetes v1.35.5；协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准
- 当前项目beta阶段，允许大规模fail-fast,不做注入测试、冒烟测试，不追求兼容性，允许大规模重构，没有持久化到fdb的数据。

## 项目规范
- 不允许AGENT新增注释或文档，除非用户主动要求
- 持久化数据的正确性由 FoundationDB 保证。只校验实际读取的数据，不为探测底层损坏额外读取。并发控制、版本匹配、MVCC 和 etcd 协议所需的检查必须保留，详见[存储校验边界](.agents/context/convention/error-handling.md#5-存储校验边界)。

## 代码导航

| 读取条件                                                                                   | 链接                                                                        |
| ------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------- |
| 了解系统整体架构、crate 职责或核心数据流时                                                 | [系统架构与依赖方向](.agents/context/arch/architecture.md)                  |
| 了解项目设计目标、etcd v3.6.5 API 子集裁减或数据/Revision 布局时                           | [设计文档与核心约束基线](.agents/context/arch/overview.md)                  |
| 编写或重构代码、调整工具链/格式化/并发与资源规范时                                         | [编程规范与工程风格](.agents/context/convention/code-style.md)              |
| 命名文件、模块、类型、方法、常量或测试用例时                                               | [命名规范](.agents/context/convention/naming.md)                            |
| 修改跨 crate / 跨模块调用或调整公开门面边界时                                              | [模块接口与依赖边界](.agents/context/convention/interfaces.md)              |
| 新增或修改错误类型、状态映射、FDB 重试或未知提交恢复逻辑时                                 | [错误处理、重试与崩溃边界](.agents/context/convention/error-handling.md)    |
| 新增或修改任何测试、调整测试命令/门控时                                                    | [测试规范](.agents/context/convention/testing.md)                           |
| 提交代码、撰写 commit message 或操作分支时                                                 | [Git 提交与分支约定](.agents/context/convention/git-conventions.md)         |
| 涉及 FoundationDB 事务模型、冲突范围、未知提交协议或原语语义时                             | [FoundationDB 领域知识](.agents/context/domain/foundationdb.md)             |
| 涉及 `foundationdb` Rust 客户端绑定、所有权、Future 或网络生命周期时                       | [FoundationDB Rust 客户端指南](.agents/context/domain/foundationdb-rust.md) |
| 涉及 etcd v3.6.5 gRPC 协议语义、Watch 顺序/水位、Lease 或 `client/v3` 行为时               | [etcd v3.6.5 协议与客户端领域知识](.agents/context/domain/etcd.md)          |
| 涉及 Kubernetes v1.35.5 `etcd3` 存储层调用模式、`cacher`/Bookmark、分页或 Lease 复用契约时 | [Kubernetes v1.35.5 存储层领域知识](.agents/context/domain/kubernetes.md)   |
| **Gemini 系列模型执行测试前必读**（了解 AGY 命令会话进程回收问题与正确的测试启停模式）     | [AGY 命令执行与测试环境说明](.agents/context/domain/agy.md)                 |

## 维护约定

- 测试命令、`fdb-tests` 门控、测试分层位置或禁止项变化时，同步更新 `.agents/context/convention/testing.md`。
- FDB 事务协议/原语使用约束变化时，同步更新 `.agents/context/domain/foundationdb.md`；Rust 客户端绑定版本或使用约束变化时，同步更新 `.agents/context/domain/foundationdb-rust.md`；目标 etcd 或 Kubernetes 版本及协议契约变化时，同步更新 `.agents/context/domain/etcd.md` 与 `.agents/context/domain/kubernetes.md`。
- 修改模块接口/依赖边界、错误语义/重试协议、代码风格、命名或提交约定时，同步更新 `.agents/context/convention/` 对应权威文档；调整架构边界、数据流、Revision/Layout 契约或 API 子集时，同步更新 `.agents/context/arch/` 对应文档。
- 移动或重命名文档时，同步更新本文件代码导航表格及所有内部交叉链接；当前仓库无自动文档检查脚本，维护后需人工核对相对路径与章节锚点可达性。