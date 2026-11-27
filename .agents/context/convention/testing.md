# 测试规范

## 边界

- 当前阶段不做注入测试与冒烟测试。
- 禁止在生产逻辑中加入 `#[cfg(test)]` 测试分支、埋点或注入钩子；仅为测试开放内部入口时须使用独立的 `#[cfg(test)] impl ...` 块。
- 公开门面黑盒测试挂在 `tests/unit/main.rs`（`config.rs`）；内部纯逻辑测试（`tests/unit/{cache,commit_status,error,layout,range,service,watch_progress,watch_stream}.rs`）与集成测试（`tests/integrate/fdb.rs` 及其子模块）通过 `#[cfg(test)] #[path = "..."]` 挂载在对应模块下（`watcher/cache.rs`、`commit.rs`、`service.rs`、`layout.rs`、`mvcc.rs`、`watcher/progress.rs`、`watcher/stream.rs`）；源文件内不放 `#[cfg(test)] mod tests` 内联测试块。
- 测试代码同受仓库规则约束：不新增注释。

## 命名

Rust 测试函数统一命名为 `test_<场景>_<行为>`：

- 场景与行为使用业务语义。
- 行为不得写成"动词 + 名词"的冗长形式，不重复场景已隐含的前置条件与显然结果；断言可由场景推断时省略行为段（`test_<场景>`）。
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
   // trivial 场景不测；默认值断言并入 test_config_load
```

## 测什么

- 测可观测行为（输入 → 输出 / 状态变化 / 错误映射），不测内部实现（私有字段、内部调用顺序、中间数据结构）。
- 持久化与线协议字节编码属于持久契约：允许逐字节 golden，期望的长度、偏移、哈希写死，不镜像实现公式。
- 每个受支持的形状至少一个成功用例；每类不支持的字段或 operation 至少一个拒绝用例。
- 写入行为由真实 FDB 测试验证；纯逻辑测试不保留 mutation 中间数组及其顺序。
- trivial 场景不测：getter/setter、unimplemented 分支、纯转发。

## 分层

- `tests/unit/`：`main.rs` 运行纯公开门面单元测试（`config.rs`），内部纯逻辑单元测试文件（`cache.rs`、`commit_status.rs`、`error.rs`、`layout.rs`、`range.rs`、`service.rs`、`watch_progress.rs`、`watch_stream.rs`）由对应 crate 内模块经 `#[cfg(test)] #[path = "..."]` 引入，不为此扩大 `lib.rs` 公开接口。
- `tests/integrate/fdb.rs` 及其子模块（`bootstrap.rs`、`kv.rs`、`range.rs`、`compact.rs`、`lease.rs`、`election.rs`、`fdb_tx.rs`）：in-crate 编译（挂在 `mvcc.rs` 下），可访问私有项（`Mvcc`、`Lessor`、`Layout`、`RevisionCodec` 等内部字段），但不扩大公开接口；纯编码单测不得混入 `fdb-tests` 门控。
- FDB 用例以随机 `cluster_id` 建独立根子空间隔离；禁止清空或复用共享数据目录。
- 缺 FDB 后端时测试失败而非 skip（beta fail-fast）。
- `fdb-tests` 门控下的测试不在默认构建里，相关检查必须显式覆盖该 feature。
- 对外协议以 etcdctl 3.6.5 对真实进程手工验收，覆盖 CAS（MOD/VERSION）、失败分支 else-get、prefix range、count_only 快路径、compact 错误映射与双实例竞争。
- Watch 用例位于 `tests/integrate/watch.rs` 及 `tests/integrate/watch/{stream,sync,publisher,progress,backpressure}.rs`，由 `fdb.rs` 经 `#[path]` 引入；使用真实 FDB 和本机 tonic TCP 服务，不增加生产测试分支。窄检查：`cargo test -p kubefoundation-core --features fdb-tests --lib 'mvcc::fdb_tests::watch_tests::'`。
- Watch 协议验收同时覆盖原生 clientv3 的 PrevKV、RequestProgress 广播、取消与重连；现有 KV 写入仍走 CAS Txn，不为验收添加独立 Put/Delete RPC。

## 门槛

提交与合入前：必须执行 `cargo +nightly fmt` 格式化并运行全量测试（纯逻辑测试与真实 FDB 测试），同时普通与 `fdb-tests` 两套 clippy 全部通过。

## 执行命令与前置条件

- **工作目录**：仓库根目录（Cargo workspace 根）。
- **FDB 集成测试前置条件**：宿主机需安装 `libfdb_c`（兼容 `fdb-7_3`），并通过 [scripts/start-fdb.sh](../../../scripts/start-fdb.sh) 启动单节点 `fdbserver`（监听 `127.0.0.1:14500` 并生成 `var/fdb.cluster`；[fdb.rs](../../../kubefoundation-core/tests/integrate/fdb.rs) 以 `../var/fdb.cluster` 相对 crate 目录读取）。
- **参考命令**（对应 [Cargo.toml](../../../Cargo.toml) 与 [kubefoundation-core/Cargo.toml](../../../kubefoundation-core/Cargo.toml)）：
  - 格式化：`cargo +nightly fmt --all`（检查：`cargo +nightly fmt --all -- --check`）
  - Clippy（默认）：`cargo clippy --workspace --all-targets -- -D warnings`
  - Clippy（含 FDB 测试）：`cargo clippy -p kubefoundation-core --features fdb-tests --all-targets -- -D warnings`
  - 纯逻辑单元测试：`cargo test --workspace`（核心单测位于 `kubefoundation-core/tests/unit/`）
  - 真实 FDB 全量集成测试：`cargo test -p kubefoundation-core --features fdb-tests --lib`
  - Watch 窄检查（开发调试用，不能替代提交前全量测试）：`cargo test -p kubefoundation-core --features fdb-tests --lib 'mvcc::fdb_tests::watch_tests::'`
