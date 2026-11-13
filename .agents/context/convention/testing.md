# 测试规范

## 当前测试边界

- 当前阶段不做注入测试与冒烟测试。
- 禁止在生产逻辑中加入 `#[cfg(test)]` 测试分支、埋点或注入钩子。测试代码挂载方式仅限 `tests/unit/` 独立测试目标，或 `tests/integrate/fdb.rs` 经 `#[path]` 的 in-crate 测试模块（见“位置与布局”）。

## 命名

Rust 测试函数统一命名为 `test_<场景>_<行为>`（`tests/unit/` 与 `tests/integrate/` 均适用）：

- 场景和行为使用业务语义。
- 行为不得写成"动词 + 名词"的冗长形式，不重复场景已经隐含的前置条件与显然结果；场景本身已隐含断言时，行为段整个省略（`test_<场景>`）。
- 行为段只在断言无法从场景推断时保留（如并发形状这类同一场景有多种可能结果的）。

## 示例

本仓库实际使用的命名：

```rust
✅ test_compact                     // 场景已隐含边界接受/拒绝，行为段省略
✅ test_tombstone_recreate          // 场景已隐含墓碑重建后 version 重置
✅ test_stale_mod_compare           // stale compare 隐含失败与 else-get 结果
✅ test_range_conversion            // 场景即转换；合法形状成组断言
✅ test_cas_unsupported             // 拒绝形状成组断言；行为段表达错误映射
✅ test_bootstrap_concurrent        // 并发形状不显然，保留行为段 concurrent
✅ test_v_param                     // 场景即编码契约；不写 places_placeholder_and_offset_suffix
```

反例：

```rust
❌ test_tombstone_recreate_resets_version
   // 复述显然结果：tombstone_recreate 已隐含 version 重置
❌ test_oversized_value_rejected
   // rejected 由 oversized 隐含，行为段无新信息
❌ test_put_get_update_delete_roundtrip
   // roundtrip 复述操作序列
❌ test_golden_l_mutation_param_is_60_bytes_with_offset_two
   // 实现细节（长度/偏移）+ 冗长
❌ test_getter / test_config_default
   // trivial 场景，不测（见下）；默认值断言并入 test_config_load
```

## 测什么、不测什么

- 测试的是模块的**可观测行为**（输入 → 输出 / 状态变化 / 错误映射），不是内部实现（私有字段、内部调用顺序、中间数据结构）。
- 持久化/线协议字节编码（如 `layout` 记录与 versionstamp 偏移）属于持久契约，允许逐字节 golden 测试；金标准中的长度、偏移、哈希必须写死期望值，不得镜像实现公式。
- trivial 场景不做测试：getter/setter、unimplemented 分支、纯转发。
- 每个受支持的转换形状至少一个成功测试；每类不支持的字段或 operation 至少一个拒绝测试。

## 位置与布局

- 纯逻辑单元测试位于 `kubefoundation-core/tests/unit/`：单一测试目标（`main.rs` 声明 `mod`，每模块一个文件：`error.rs`、`rev.rs`、`value.rs`、`layout.rs`、`config.rs`、`counter.rs`、`service.rs`）。作为集成测试目标编译，**只经 crate 公共 API 访问**；被测纯函数需要暴露为 `pub`（先例：`store::fast_path_resource`、`service::kv::{to_query, to_cas}`）。写入行为由真实 FDB 测试验证，不保留 mutation 中间数组及其顺序测试。
- 真实 FDB 测试文件位于 `kubefoundation-core/tests/integrate/fdb.rs`，通过 `store.rs` 内 `#[cfg(all(test, feature = "fdb-tests"))] #[path = "../tests/integrate/fdb.rs"] mod fdb_tests;` 挂入 crate，**in-crate** 编译：可访问私有项（如 `resolve_unknown`）与 `Store` 内部构造，不经公共 API、不扩大公开接口。两类测试不得混放。
- FDB 测试一律通过 `StoreOptions.directory = ["kf-test", <随机 tag>]` 建独立目录隔离；**禁止清空/复用共享 FDB 数据目录**。
- 纯逻辑测试不使用 `#[path]` 把测试文件挂回 lib 模块树；FDB in-crate 测试是唯一 `#[path]` 例外（见上）。源文件内不放 `#[cfg(test)] mod tests` 内联测试块。
- 测试代码同受仓库规则约束：不新增注释。

## 运行

```bash
cargo test --workspace --locked        # 纯逻辑单元测试（tests/unit）
bash scripts/start-fdb.sh              # 启动本机 FDB（单机 memory 后端，var/fdb.cluster，127.0.0.1:14500）
cargo test -p kubefoundation-core --features fdb-tests --locked --lib   # 真实 FDB 测试
cargo fmt --check
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo clippy -p kubefoundation-core --features fdb-tests --locked --all-targets -- -D warnings
```

- 根 Cargo.toml `default-members = ["kubefoundation"]`：裸 `cargo test` 只测 bin，纯逻辑测试**必须**带 `--workspace`。
- `fdb-tests` 是 `kubefoundation-core` 的 Cargo feature，门控真实 FDB 测试；**缺后端（`var/fdb.cluster` 不可用）时测试失败而非 skip**（beta fail-fast 定位）。
- `tests/integrate/fdb.rs` 仅在 `cfg(test)` + `fdb-tests` 下编译，默认 clippy 不覆盖，故 feature 版 clippy 必须单独执行；`cargo fmt --check` 会随 `#[path]` 覆盖该文件。
- 提交前门槛：纯逻辑全绿 → fdb-tests 全绿 → fmt/clippy（含 fdb-tests）0 告警。

## etcdctl 互通（手动验收）

服务端点验收用 etcdctl 3.6.5 手工执行（spec §9 互通清单的权威形态）：

```bash
cargo build --release --locked -p kubefoundation
./target/release/kubefoundation --config var/kubefoundation.yaml   # 默认监听 127.0.0.1:12379
ETCDCTL_ENDPOINTS=http://127.0.0.1:12379
```

- 最小集：CAS txn（MOD 与 VERSION 两种 compare）、失败分支 else-get 返回完整 value、prefix range、count_only（资源根前缀命中快路径且与任意范围精确计数一致）、compact 后 `--rev` 低于水位报 `etcdserver: mvcc: required revision has been compacted`（逐字节）、错误 message 可识别。
- 双实例竞争：第二实例改端口（如 12380）同库启动；两端口并发 CAS 同一 key 恰一个 SUCCESS；member_id 唯一、cluster_id 一致（`get -w json` 的 header）。
- etcdctl `txn -i` 语法注意：op 用空格分隔（`put /k v`、`del /k`、`get /k`），不是 `put("k","v")`；heredoc 每段（compare/success/failure）之间留空行，**末尾也要空行**，否则 etcdctl 报 `Error: EOF`（stdin 解析问题，非服务端故障）。
- `etcdctl put`（直接 KV.Put）预期 Unimplemented；`--consistency=s`（serializable）预期 InvalidArgument——都是合法验收点。

## 维护

- 命令、`fdb-tests` 门控、测试分层位置或禁止项变化时更新本文档；stage 级验收清单以 `.agents/docs/stages/fdb-kv-core/spec/fdb-kv-core-spec.md` §9 为权威。
