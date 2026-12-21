# Git 提交与分支约定

## 1. 现有实践

### 1.1 提交信息格式

提交信息主要采用 Conventional Commits 形式：

```text
<type>(<scope>): <imperative summary>
```

- **常见 type**：`feat`、`refactor`、`test`、`perf`、`docs`、`build`
- **常见 scope**：`core`、`proto`、`watch`、`context`、`scripts`（无局部范围时可省略 scope，如 `docs: ...`、`build: ...`、`test: ...`）
- **语言**：一律使用英文。

### 1.2 分支与工作流

- 本地默认工作分支为 `main`（`.git/HEAD`），远端 `origin` 指向 `git@github.com:13eholder/KubeFoundation.git`，`branch.main.merge` 配置为 `refs/heads/master`（`.git/config`）。
- 历史记录包含 `rebase` 与 `commit --amend` 操作，保持线性提交历史。

## 2. 已确立规范

- **提交前门控**：提交代码前**必须**执行 `hawkeye check`（新增 `.rs` 文件先用 `hawkeye format` 补齐版权头）、`cargo +nightly fmt` 格式化并运行全量测试（含纯逻辑单元测试与 `--features fdb-tests` 真实 FDB 测试）及 clippy 检查，详细命令与前置条件见 [testing.md](./testing.md)。
