# Git 提交与分支约定

## 1. 提交信息格式

采用 Conventional Commits，一律使用英文：

```text
<type>(<scope>): <imperative summary>
```

- **常见 type**：`feat`、`fix`、`refactor`、`perf`、`test`、`docs`、`chore`、`build`
- **常见 scope**：`core`、`proto`、`watch`、`context`、`scripts`（无局部范围时可省略）

## 2. 分支与工作流

- 本地默认分支 `main` 跟踪远端 `origin/master`（`git@github.com:13eholder/KubeFoundation.git`）。
- 保持线性提交历史（支持 `rebase` 与 `commit --amend`）。

## 3. 提交前门控

提交前必须完成版权头校验（`hawkeye check`）、格式化（`cargo fmt --all`）、全量测试与两套 clippy，详见 [testing.md](./testing.md#4-提交前门控与执行命令)。
