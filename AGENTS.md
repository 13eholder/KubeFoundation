## 项目定位

- 唯一上层应用：Kubernetes v1.35.5；协议与行为对标 etcd v3.6.5，实现范围以 Kubernetes 实际使用的 API 子集为准
- 当前项目beta阶段，允许大规模fail-fast,不做注入测试、模拟测试、冒烟测试，不追求兼容性，允许大规模重构，没有持久化到fdb的数据。

## 项目规范
- 不允许AGENT新增注释或文档，除非用户主动要求

## 代码导航

| 读取条件                                | 链接                                  |
| --------------------------------------- | ------------------------------------- |
| 新增或修改任何测试、调整测试命令/门控时 | .agents/context/convention/testing.md |
| 涉及 FoundationDB 事务、提交恢复、冲突范围、编码、历史读取、租约回收或客户端生命周期时 | [FoundationDB 领域知识](.agents/context/domain/foundationdb.md) |

## 维护约定

- 测试命令、`fdb-tests` 门控、测试分层位置或禁止项变化时，同步更新 `.agents/context/convention/testing.md`。
- FDB binding/API、提交恢复、key/value 编码、恢复证据保留或客户端生命周期变化时，同步更新 `.agents/context/domain/foundationdb.md`。