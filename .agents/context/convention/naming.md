# 命名规范

> 来源核验状态：测试命名部分已确立于 `testing.md`；代码实体命名部分基于现有仓库源码样本归纳（核验日期：2026-11-17）。

## 1. 现有实践（源码观察）

以下命名模式观测自 [Cargo.toml](../../../Cargo.toml)、[kubefoundation-core/src/](../../../kubefoundation-core/src/lib.rs) 与 [kubefoundation-core/tests/](../../../kubefoundation-core/tests/unit/main.rs)：

| 实体                 | 观察到的命名模式                                                        | 样本                                                                                        |
| -------------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| Crate 目录与包名     | `kebab-case`，以 `kubefoundation` 为前缀                                | `kubefoundation-proto`、`kubefoundation-core`、`kubefoundation`                             |
| 库目标名             | `snake_case`                                                            | `kubefoundation_proto`、`kubefoundation_core`                                               |
| 模块与文件           | 小写 `snake_case`，子模块置于同名目录下（不使用 `mod.rs`）              | `mvcc.rs` + `mvcc/compact.rs`、`layout.rs` + `layout/lease.rs`                            |
| 公共领域/服务类型    | `PascalCase` 简洁名词                                                   | `ClusterSession`、`Backend`、`RangeQuery`、`CasTxn`、`KvService`、`WatchService`            |
| 持久化记录结构体     | `PascalCase` + `Record` / `Header` 后缀                                 | `LatestRecord`、`ChangeRecord`、`LeaseRecord`、`LeaderEpochRecord`、`ValueHeader`           |
| Layout 键打包 / 解包 | `pack_<目标>_key` / `unpack_<目标>_key` / `<目标>_range`                | `pack_latest_key`、`pack_value_versionstamped_key`、`change_bucket_range`                   |
| 编解码方法           | `encode` / `encode_versionstamped` / `decode`                           | `LatestRecord::encode`、`LeaderEpochRecord::decode`                                         |
| 协议转换函数         | `to_<目标模型>`                                                         | `to_query`、`to_cas`（[service/kv.rs](../../../kubefoundation-core/src/service/kv.rs)）     |
| 事务准备辅助方法     | `prepare_<动作>`                                                        | `prepare_cas`、`prepare_compact`、`prepare_renew`                                           |
| 常量                 | `SCREAMING_SNAKE_CASE`                                                  | `MAX_ATTEMPTS`、`CHUNK_SIZE`、`CHANGE_BUCKETS`、`SCHEMA_VERSION`、`SUB_*`、`REQUEST_KIND_*` |
| 单元测试文件         | 按被测模块命名置于 `kubefoundation-core/tests/unit/`，在 `main.rs` 注册 | `config.rs`、`error.rs`、`range.rs`、`service.rs`                                           |