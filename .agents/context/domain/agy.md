# AGY 命令执行与测试环境说明

## 1. 遇到的问题与错误原因

1. **会话结束回收后台子进程**：`run_command` 每次调用均在独立会话中执行。当 `IsDaemon` 为默认 `false` 时，命令返回后运行环境会清理该会话产生的后台子进程。
2. **`start-fdb.sh` 单独执行后进程失效**：[start-fdb.sh](../../../scripts/start-fdb.sh) 内部使用 `nohup ... &` 拉起 `fdbserver` 后即退出并返回成功。在单独的 `run_command` 中执行该脚本时，`fdbserver` 会在该命令退出时被一并回收。
3. **测试误判与连接阻塞**：[var/fdb.cluster](../../../var/fdb.cluster) 在停止后仍会保留，不能作为 `fdbserver` 存活依据。在 `fdbserver` 未存活的情况下执行 `cargo test -p kubefoundation-core --features fdb-tests --lib`，FDB 客户端会持续等待 `127.0.0.1:14500` 响应，导致用例长时间卡死（提示 `has been running for over 60 seconds`）。

## 2. 正确使用模式

### 模式一：单会话启停闭环（推荐）

将服务启动、集成测试与服务清理合并在同一次 `run_command` 中，保证 `fdbserver` 在测试期间持续存活并在退出时回收：

```bash
./scripts/start-fdb.sh && cargo test -p kubefoundation-core --features fdb-tests --lib; status=$?; ./scripts/down-fdb.sh >/dev/null 2>&1 || true; exit $status
```

### 模式二：守护任务跨命令复用

若需在多条命令间复用后端服务，启动长驻进程时必须显式设置 `IsDaemon: true`，并在后续测试完成后通过 `manage_task` 终止或执行 [down-fdb.sh](../../../scripts/down-fdb.sh) 清理。

### 状态核验与卡死处理

- **核验连通性**：测试前使用 `fdbcli -C var/fdb.cluster --exec "status minimal" --timeout 3` 或 `pgrep -a fdbserver` 确认服务真正就绪，勿仅凭 `var/fdb.cluster` 文件存在判断。
- **卡死止损**：若测试超过 60 秒无进展，先通过 `manage_task` 检查并 `kill` 阻塞任务，确认 `fdbserver` 存活状态后再按模式一重新执行。
