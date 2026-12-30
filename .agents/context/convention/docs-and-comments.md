# 开源文档与源码注释规范

本文定义仓内面向人类读者的开源文档（`README*`、`docs/`）与 Rust 源码注释（`//!`、`///`、`//`）的语言、分层边界、触发护栏与防腐蚀约束。

## 1. 信息分层与归属边界

三类文本各司其职，禁止跨层抄写与重复维护：

| 层级 | 位置 | 语言 | 唯一负责的内容 |
| --- | --- | --- | --- |
| **开源文档** | [README.md](../../../README.md)、`README.zh-CN.md`、`docs/` | 中英双语（各一份） | 面向使用者、运维与审计者的项目定位、架构原理、协议兼容边界、配置部署与可观测性 |
| **源码注释** | 各 crate `.rs` 文件（`//!`、`///`、`//`） | 全英文 | 紧贴代码的模块边界、API/编解码契约、不变量与反直觉实现警示 |
| **Agent 上下文** | [AGENTS.md](../../../AGENTS.md)、`.agents/context/` | 中文 | 面向编码 Agent 的硬约束、依赖矩阵、错误/重试红线、门控命令与外部领域契约（见 [context-docs.md](./context-docs.md)） |

## 2. 开源文档规范

### 2.1 双语同步与目录布局

- **先中后英**：所有开源文档先编写中文稿并经用户逐篇敲定，定稿后再统一翻译为对应英文版，保持章节结构与技术事实一致。
- **对称目录（1 + 4 套件）**：
  - 根目录：`README.md`（英文主入口）与 `README.zh-CN.md`（中文入口），顶部互链。
  - `docs/zh-CN/`：`architecture.md`、`protocol.md`、`operations.md`、`benchmarks.md`。
  - `docs/en/`：`architecture.md`、`protocol.md`、`operations.md`、`benchmarks.md`。
  - `docs/assets/`：配套架构 SVG 图表（沿用 [system-architecture.svg](../../../docs/assets/system-architecture.svg) 的视觉规范）与性能压测实测图（PNG）；每篇是否新增图表及图表形式在讨论该篇内容时由用户指定。

### 2.2 各篇职责边界

| 文档 | 唯一负责的内容 | 明确禁止放入 |
| --- | --- | --- |
| `README.md` / `README.zh-CN.md` | 项目定位、核心特性与明确非目标、性能表现摘要、嵌入系统架构图、快速构建与启动示例、`docs/` 导航 | 长篇协议矩阵、全量配置表或内部实现细节 |
| `architecture.md` | 三 crate 与六层模块分工、FDB 6 子空间与 `CommitVersion ↔ Revision` 映射、线性读写 / Watch 发布与恢复 / Active-Standby 围栏 / 租约与物理压缩机制 | 私有函数名、易变调优参数或变更流水账 |
| `protocol.md` | etcd v3.6.5 API 支持与拒绝矩阵、针对 Kubernetes v1.35.5 `etcd3` 的语义对齐点与原生 etcd 已知差异 | 内部数据结构或 FDB 键布局复述 |
| `operations.md` | TOML 配置分段与关键约束、Admin HTTP（`/healthz`、`/readyz`、`/metrics`）、主备切换与优雅停机、Prometheus 关键指标、容量规划与缓存调优要点 | 源码内部任务调度细节或开发态测试命令 |
| `benchmarks.md` | 裸 KV 基准、大规模 K8s 控制面压测结果、延迟拆解、瓶颈归因与缓存消融实验数据 | 博客式叙事、压测脚本调试流水账或重复运维配比公式 |

## 3. 源码注释规范

### 3.1 触发护栏与生产流程

- **日常防膨胀**：常规开发与重构中，Agent **默认不主动新增**开源文档或源码注释。
- **防漂移义务**：修改已有注释覆盖的逻辑、签名或行为时，**必须同步更新或删除**相邻注释，禁止留下过时说明。
- **专项补注闭环**：仅在用户明确发起文档/注释任务时成批增补，源码注释优先采用“**只读提案 → 人工削减 → 落盘编写 → 门控校验**”流程。
- **测试代码**：`tests/` 下默认零注释；仅允许在极端反直觉的底层契约断言处保留极短英文说明。

### 3.2 语言与文风

- 全仓 `.rs` 源码注释统一使用**英文**简洁技术散文。
- 零情绪修饰词、零感叹号、零 emoji；仅陈述静态事实与契约，不写过程性叙述。

### 3.3 三层分级标准

| 层级 | 标记 | 覆盖范围 | 写作要求 |
| --- | --- | --- | --- |
| **L1 模块头** | `//!` | 3 个 crate 根文件（`lib.rs` / `main.rs`）与 `kubefoundation-core` 17 个顶层模块入口 | 3~8 行，写清模块职责边界、核心不变量与关键模块/类型链接 |
| **L2 契约文档** | `///` | [kubefoundation-core/src/lib.rs](../../../kubefoundation-core/src/lib.rs) 重导出的公开门面项（含公开方法与 `Config` 字段）及关键跨模块 `pub(crate)` 契约（`rev`、`layout`、`command`、`commit`、`fdb`、`election`、`cluster_meta` 等） | 首行一句话摘要；仅在非显而易见时补充 `# Invariants` / `# Errors` / `# Panics` / `# Concurrency`；引用符号一律使用 Rustdoc intra-doc links（`` [`Type`] ``） |
| **L3 实现警示** | `//` | 局部反直觉逻辑与隐性陷阱处 | 仅解释 Why / Ordering / Trade-off：并发与锁边界（不跨 `.await`、`Drop` 取消）、FDB 非快照围栏/冲突范围/versionstamp/`unknown_result` 恢复、etcd/K8s 协议怪癖与性能取舍 |

### 3.4 反面清单（严禁写入）

1. 复述代码字面意思（What）。
2. 步骤编号型注释（`// 1. ... // 2. ...`）；若需分段应提炼辅助函数。
3. 时间线或修改叙事（`// Fixed ...`、`// Updated ...`、`// Previously ...`）。
4. 对显而易见的字段、getter、构造器或常规单测凑字数。
5. 在源码中重复 `.agents/context/` 已定义的全局架构背景或工程规则。

### 3.5 防腐蚀校验

所有源码文档注释与内部 intra-doc links 均纳入提交前 Rustdoc 门控（`--document-private-items` + `-D warnings`），完整命令见 [testing.md](./testing.md#4-提交前门控与执行命令)。
