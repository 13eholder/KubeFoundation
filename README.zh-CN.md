# KubeFoundation

[![CI](https://github.com/13eholder/KubeFoundation/actions/workflows/ci.yml/badge.svg)](https://github.com/13eholder/KubeFoundation/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.96.1-orange.svg)](rust-toolchain.toml)

[English](README.md) | 简体中文

基于 **FoundationDB 7.3** 的 **Kubernetes（K8s）存储后端**与大规模控制面 **etcd 替代方案**，使用 Rust 实现 **Kubernetes v1.35.5**（`kube-apiserver`）所需的 **etcd v3.6.5** 协议子集。

KubeFoundation 将 `kube-apiserver` 的 `etcd3` 存储语义直接映射到 FoundationDB 的分布式事务、MVCC 键空间与原子版本号之上，由 FDB 承担多副本容灾与横向扩展，上层保持精简的 Active-Standby 无状态计算层；在 3 节点本地 NVMe 硬件上，已验证可支撑 **50,000 节点 / 100 万 Pod** 的大规模集群扩容与滚动更新。

> **设计与实践专栏**：项目动机、架构取舍、实现解析与性能压测见作者的[知乎专栏](https://www.zhihu.com/column/c_2112127246655923862)与[个人博客](https://13eholder.github.io/)。

---

## 核心特性

- **线性一致 KV 与单键 CAS**：基于 FDB 事务与非快照选主围栏实现 `KV.Txn` 与 `KV.Range`（`Point` / `Count` / `List` / `Page`），对 `/registry/` 前缀计数提供 O(1) 原子计数快路径。
- **无损 Revision 映射**：将 FDB 10 字节 `CommitVersion` 与 etcd 64 位 `revision` 无损双向编解码，无需额外部署全局发号器。
- **高吞吐 Watch 与历史追赶**：正常路径经内存环形缓冲扇出，滞后或断连订阅者通过全局有序变更日志与区间去重缓存回读追赶，支持 `prev_kv` 与周期/手动 `ProgressRequest`。
- **Active-Standby 选主与围栏**：基于 FDB 元数据键完成竞选、租约续期、自围栏与主动卸任，防脑裂并支持无缝故障切换。
- **持久化租约与限速物理压缩**：租约到期索引完全持久化于 FDB（无内存状态表），`KV.Compact` 支持逻辑推进与 `physical = true` 阻塞等待，后台分片限速回收历史版本。
- **云原生可观测性**：结构化 JSON 日志、Admin HTTP（`/healthz`、`/readyz`、`/metrics`）与 Prometheus 指标导出。

## 明确非目标

KubeFoundation 面向 Kubernetes `etcd3` 实际调用子集裁减，**并非**通用全量 etcd 替代品：

- **不实现独立 KV 写 RPC**：拒绝 `KV.Put` 与 `KV.DeleteRange`，写入统一经 `KV.Txn` 执行（与 Kubernetes `etcd3` 行为一致）。
- **不实现完整 Lease / Maintenance / Auth / Cluster 集群管理 API**：租约仅支持自动分配 ID 的 `LeaseGrant`（无 `LeaseRevoke` / `LeaseKeepAlive`），运维接口仅支持 `Maintenance.Status`。
- **不做实例间 Raft 复制**：持久性与一致性由底层 FoundationDB 集群保障，KubeFoundation 进程间仅以单活 Active-Standby 协作。

---

## 性能表现

### Kubernetes 集群承载规模

在相同的 3 节点本地 NVMe 物理存储硬件上，对比**单实例 KubeFoundation + 3 节点 FoundationDB** 与 **3 节点原生 etcd v3.6.5**。测试运行原生 Kubernetes v1.35.5 控制面，使用 KWOK 模拟大规模节点与 Pod（每节点 20 个 Pod），依次完成**大规模扩容**与**并发滚动更新**全流程（达标标准参考 Kubernetes 官方 SLO：普通 API 请求 P99 `< 1s`、LIST 请求 P99 `< 30s`、全程零 `5xx`/`429` 错误）：

| 单 Pod 对象大小 | 原生 etcd v3.6.5 达标上限 | KubeFoundation 已验证上限 | KubeFoundation 关键表现 |
| --- | --- | --- | --- |
| **约 6.6 KiB**（4 KiB 负载） | 2,000 节点 / 4 万 Pod | **50,000 节点 / 100 万 Pod（25x）** | API 写/删 P99 最高 `496 ms`，CPU 均值 `5.6` 核 |
| **约 22.6 KiB**（20 KiB 负载） | `< 2,000` 节点（滚动更新未达标） | **40,000 节点 / 80 万 Pod（> 20x）** | API 写/删 P99 最高 `613 ms`，CPU 均值 `6.1` 核 |

![K8s 控制面最大承载规模对比](docs/assets/benchmark-k8s-scale.png)

在上述规模下，存储层仍有较大余量，集群扩展瓶颈已转移至 Kubernetes 控制面组件与网络带宽。

### 裸 KV 混合读写吞吐

在相同 3 节点本地 NVMe 硬件上，使用 `etcd benchmark` 对比纯 KV 读写表现（20% 强一致读 + 80% 事务写，Value 大小覆盖 `256 B` 至 `32 KiB`，并发最高 4,000）：

| 对比项 | 原生 etcd v3.6.5 | KubeFoundation |
| --- | --- | --- |
| **高并发稳定性** | 并发升高后触发拒写，累计错误率 `4.25%` | **近 1 亿次请求 0 错误** |
| **零错误峰值吞吐** | `5.9k–29.4k QPS` | **`6.6k–34.6k QPS`**（小对象领先 `18%–31%`，其余档位持平或领先） |

![裸 KV 混合读写峰值吞吐对比](docs/assets/benchmark-kv-peak-qps.png)

完整的测试方法、延迟拆解与前后端缓存消融实验见[性能基准与缓存消融](docs/zh-CN/benchmarks.md)。

---

## 系统架构

![KubeFoundation 系统架构](docs/assets/system-architecture.svg)

工作区为严格单向依赖的三个 crate：

| Crate | 职责 |
| --- | --- |
| `kubefoundation-proto` | 编译并导出 vendored etcd v3.6.5 Protobuf / gRPC 服务定义 |
| `kubefoundation-core` | FDB 事务驱动、Revision 映射、6 子空间布局、MVCC 存储与缓存、Watch 引擎、选主围栏、租约回收、物理压缩、指标与 gRPC Service |
| `kubefoundation` | CLI 与守护进程入口：TOML 配置加载、JSON 日志、Admin HTTP、选主启动、tonic gRPC 服务与优雅停机 |

---

## 快速开始

### 环境要求

- **Rust**：`1.96.1`（见 [rust-toolchain.toml](rust-toolchain.toml)，Edition 2024）
- **FoundationDB**：7.3.x 集群，且运行主机已安装兼容 `fdb-7_3` 的 `libfdb_c` 动态库

### 构建

```bash
cargo build --release
```

编译产物位于 `target/release/kubefoundation`。

### 最小配置

创建 `kubefoundation.toml`（仅以下 3 项为必填，其余分段使用默认值；未知字段将被拒绝）：

```toml
cluster_id = 1

[listen]
client = "127.0.0.1:2379"
admin = "127.0.0.1:2381"

[fdb]
cluster_file = "/etc/foundationdb/fdb.cluster"
```

本地开发调试可使用仓库自带脚本快速拉起单节点内存 FDB（默认生成 `var/fdb.cluster`）：

```bash
./scripts/start-fdb.sh
```

### 启动与验证

```bash
./target/release/kubefoundation --config kubefoundation.toml
```

当实例赢得选主并完成 gRPC 监听后，`/readyz` 返回 `200 OK`：

```bash
# 探针检查
curl -sf http://127.0.0.1:2381/healthz
curl -sf http://127.0.0.1:2381/readyz

# 使用 etcdctl (v3.6.5) 验证服务状态与前缀计数读
etcdctl --endpoints=127.0.0.1:2379 endpoint status -w table
etcdctl --endpoints=127.0.0.1:2379 get /registry/ --prefix --count-only
```

> 写入操作请使用 `KV.Txn`（例如 `etcdctl txn` 或 `kube-apiserver`），直接调用 `KV.Put` / `KV.DeleteRange` 会按协议裁减规则被拒绝。

---

## 文档导航

- [系统架构与核心机制](docs/zh-CN/architecture.md)：分层架构、Revision 映射、FDB 6 子空间布局、选主围栏、缓存重试与读写/Watch/回收原理
- [协议兼容与边界](docs/zh-CN/protocol.md)：etcd v3.6.5 API 支持与拒绝矩阵、Kubernetes `etcd3` 语义对齐与已知差异
- [部署、配置与可观测性](docs/zh-CN/operations.md)：全量 TOML 配置参考、Admin 探针、主备切换与优雅停机、Prometheus 指标与容量规划
- [性能基准与缓存消融](docs/zh-CN/benchmarks.md)：裸 KV 对比、大规模 K8s 控制面极限压测、延迟拆解与前后端缓存消融实验

---

## 许可证

本项目采用 [Apache License 2.0](LICENSE) 开源许可。
