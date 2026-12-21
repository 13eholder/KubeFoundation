# 测试规范与环境说明

## 1. 边界与分层

- 当前阶段不做注入测试与冒烟测试；测试代码注释约束见 [docs-and-comments.md](./docs-and-comments.md#31-触发护栏与生产流程)。
- 禁止在生产逻辑中加入 `#[cfg(test)]` 测试分支、埋点或注入钩子；仅为测试开放内部入口时须使用独立的 `#[cfg(test)] impl ...` 块并控制在最小范围。
- 缺 FDB 后端时直接失败而非 skip（fail-fast）；`fdb-tests` 门控下的测试不在默认构建中，提交前检查必须显式覆盖该 feature。

| 分层 | 位置与挂载方式 | 约束与职责 |
| --- | --- | --- |
| 公开门面单测 | `kubefoundation-core/tests/unit/main.rs` | 无 FDB 依赖，仅通过 `kubefoundation_core` 公开门面做黑盒纯逻辑测试，默认 `cargo test --workspace` 执行 |
| 模块白盒单测 | `kubefoundation-core/tests/unit/<module>.rs`（经 `#[cfg(test)] #[path = "..."]` 挂载在所属源码模块下） | 无 FDB 依赖；源文件内不放内联 `#[cfg(test)] mod tests` 块，也不为单测扩大公开 API |
| 外部黑盒集成测试 | `kubefoundation-core/tests/integrate/`（独立 `[[test]]` target，`required-features = ["fdb-tests"]`） | 编译期强约束仅访问公开门面与 gRPC 协议；每用例以随机 `cluster_id` 隔离根子空间，禁止清空或复用共享数据目录 |
| 存储持久层契约测试 | `kubefoundation-core/tests/storage/fdb.rs`（经 `#[cfg(all(test, feature = "fdb-tests"))]` 挂载于 `src/mvcc.rs`） | 极瘦白盒 FDB 子集：仅覆盖公开 gRPC API 无法构造或观测的底层契约（[实际读取的数据校验](./error-handling.md#4-存储校验边界)、物理 compact 字节清理、租约索引状态转换、FDB conflict barrier fencing、不可重试系统键错误）；禁止混入纯逻辑单测或演变为白盒业务集成测试 |

对外协议验收可使用 `etcdctl 3.6.5` 与原生 `client/v3` 对真实进程验证 CAS、失败分支 else-get、prefix range、`count_only` 快路径、compact 错误映射、双实例竞争以及 Watch 的 `PrevKV`、`RequestProgress` 广播、取消与重连。

## 2. 命名规范

Rust 测试函数统一命名为 `test_<场景>_<行为>`：

- 场景与行为使用业务语义。
- 行为不得写成“动词 + 名词”的冗长形式，不重复场景已隐含的前置条件与显然结果；断言可由场景推断时省略行为段（`test_<场景>`）。
- 行为段只在断言无法从场景推断时保留（如并发形状这类同一场景有多种可能结果的）。

示例：

```rust
✅ test_compact                     // 边界接受/拒绝已由场景隐含
✅ test_tombstone_recreate          // 墓碑重建已隐含 version 重置
✅ test_stale_mod_compare           // stale compare 已隐含失败与 else-get 结果
✅ test_range_conversion            // 场景即转换；合法形状成组断言
✅ test_cas_unsupported             // 拒绝形状成组断言；行为段表达错误映射
✅ test_bootstrap_concurrent        // 并发形状不显然，保留行为段
✅ test_v_param                     // 场景即编码契约
```

反例：

```rust
❌ test_tombstone_recreate_resets_version
   // 复述显然结果
❌ test_oversized_value_rejected
   // rejected 由 oversized 隐含，行为段无新信息
❌ test_put_get_update_delete_roundtrip
   // roundtrip 复述操作序列
❌ test_golden_l_mutation_param_is_60_bytes_with_offset_two
   // 实现细节（长度/偏移）+ 冗长
❌ test_getter / test_config_default
   // trivial 场景不测，也不写死默认调优常量
```

## 3. 测什么

- 测可观测行为（输入 → 输出 / 状态变化 / 错误映射），不测内部实现（私有字段、内部调用顺序、中间数据结构）。
- 持久化与线协议字节编码属于持久契约：允许逐字节 golden，期望长度、偏移、哈希写死，不镜像实现公式。
- 每个受支持的请求形状至少一个成功用例；每类不支持的字段或操作至少一个拒绝用例。
- 写入行为由真实 FDB 测试验证；纯逻辑测试不保留 mutation 中间数组及其顺序。
- trivial 场景不测：getter/setter、unimplemented 分支、纯转发。

## 4. 提交前门控与执行命令

提交与合入前**必须**全部通过：版权头检查、格式化、Rustdoc 校验、默认与 `fdb-tests` 两套 clippy、以及纯逻辑单测 + 存储契约 + 黑盒 FDB 集成全量测试。

- **工作目录**：仓库根目录。
- **FDB 测试前置**：宿主机需安装兼容 `fdb-7_3` 的 `libfdb_c`，并通过 [scripts/start-fdb.sh](../../../scripts/start-fdb.sh) 启动单节点 `fdbserver`（监听 `127.0.0.1:14500`，生成 `var/fdb.cluster`）。
- **参考命令**：
  - 版权头：`hawkeye format` / `hawkeye check`
  - 格式化：`cargo fmt --all`（检查：`cargo fmt --all -- --check`）
  - Rustdoc：`RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace --document-private-items`
  - Clippy（默认）：`cargo clippy --workspace --all-targets -- -D warnings`
  - Clippy（含 FDB 测试）：`cargo clippy -p kubefoundation-core --features fdb-tests --all-targets -- -D warnings`
  - 纯逻辑单元测试：`cargo test --workspace`
  - 真实 FDB 全量测试（单测 + 存储契约 + 黑盒集成）：`cargo test -p kubefoundation-core --features fdb-tests`
  - 仅黑盒集成测试：`cargo test -p kubefoundation-core --features fdb-tests --test integrate`
  - 仅存储契约测试：`cargo test -p kubefoundation-core --features fdb-tests --lib storage_tests::`
  - 窄范围调试（不能替代全量测试）：`cargo test -p kubefoundation-core --features fdb-tests --test integrate watch::`

## 5. AGY 环境执行 FDB 测试注意事项（Gemini 必读）

- **问题根因**：`run_command` 每次调用都在独立会话中运行，默认 `IsDaemon: false` 下命令退出时会回收该会话派生的全部后台子进程。[start-fdb.sh](../../../scripts/start-fdb.sh) 用 `nohup ... &` 拉起 `fdbserver` 后立即返回，若单独调用，该 `fdbserver` 会随会话退出被杀掉；而残留的 `var/fdb.cluster` 会让后续 FDB 测试持续等待 `127.0.0.1:14500` 直至超时卡死。
- **模式一：单会话启停闭环（推荐）**：将启动、测试与清理合并在同一次 `run_command` 中：
  ```bash
  ./scripts/start-fdb.sh && cargo test -p kubefoundation-core --features fdb-tests; status=$?; ./scripts/down-fdb.sh >/dev/null 2>&1 || true; exit $status
  ```
- **模式二：守护任务跨命令复用**：若需跨多条命令复用 `fdbserver`，启动时必须显式设置 `IsDaemon: true`，测试结束后通过 `manage_task` 终止或执行 [down-fdb.sh](../../../scripts/down-fdb.sh) 清理。
- **核验与止损**：勿仅凭 `var/fdb.cluster` 存在判断服务存活，应使用 `fdbcli -C var/fdb.cluster --exec "status minimal" --timeout 3` 或 `pgrep -a fdbserver` 确认；若测试超 60 秒无进展，立即 `kill` 阻塞任务并按模式一重跑。
