# 性能基准与缓存消融

[English](../en/benchmarks.md) | 简体中文

本文汇总 KubeFoundation 在三类基准测试中的实测表现与瓶颈分析：裸 KV 混合读写对比（`etcd benchmark`）、大规模 Kubernetes v1.35.5 控制面压测（Deploy + Steady + Rollout），以及前后端缓存消融实验。

> 完整时序监控图与实验过程记录见作者的[博客原文（大规模 K8s 压测与消融）](https://13eholder.github.io/2026/12/30/KubeFoundation-%E5%A4%A7%E8%A7%84%E6%A8%A1K8S%E8%B4%9F%E8%BD%BD%E5%8E%8B%E6%B5%8B%E4%B8%8E%E7%BC%93%E5%AD%98%E6%B6%88%E8%9E%8D%E5%88%86%E6%9E%90/)、[etcd 基线压测原文](https://13eholder.github.io/2026/12/16/KubeFoundation-K8S%E8%B4%9F%E8%BD%BD%E4%B8%8B%E7%9A%84etcd%E6%80%A7%E8%83%BD%E6%B5%8B%E8%AF%95/)与[知乎专栏](https://www.zhihu.com/column/c_2112127246655923862)。落地部署的缓存配比与估算公式见[部署、配置与可观测性](operations.md#5-容量规划与缓存调优)。

---

## 1. 测试环境与达标口径

### 1.1 硬件拓扑

全部测试在同一套 10 Gb/s 全双工物理集群上完成；对比原生 etcd v3.6.5 时，底层存储均使用相同的 3 台物理机与 3 块本地 NVMe：

| 节点角色 | CPU 与内存 | 存储盘与网络 |
| --- | --- | --- |
| FoundationDB / etcd 存储节点 × 3 | 2 × Intel Xeon Gold 5218R（40C/80T；其中 1 台为 5218 32C），各 128 GiB DDR4 | 各单块 KIOXIA EXCERIA PRO 2TB NVMe（ext4）；10 Gb/s |
| KubeFoundation 节点 × 1 | 裸 KV：2 × Xeon 6520P（48C/96T），256 GiB DDR5<br>K8s 压测：2 × Xeon Gold 6554S（72C/144T），512 GiB DDR5 | 本地不落盘；10 Gb/s |
| `kube-apiserver` 节点 × 1 | 2 × Intel Xeon 6520P（48C/96T），256 GiB DDR5 | Samsung 990 PRO 2TB；10 Gb/s |
| 控制面与发压节点 × 1（KCM、Scheduler、压测脚本） | 2 × Intel Xeon Gold 5218R（40C/80T），128 GiB DDR4 | KIOXIA EXCERIA PRO 2TB；10 Gb/s |
| KWOK 模拟节点测试机 × 2（4 分片 + Prometheus） | 各 2 × Intel Xeon Gold 5218R（40C/80T），128 GiB DDR4 | 本地 NVMe；10 Gb/s |

FoundationDB 部署为 3 节点双副本、`ssd-redwood-1` 存储引擎（每存储节点运行 2 个 storage 进程与 1 个 log 进程）。

### 1.2 K8s 压测流程与达标标准

使用原生 Kubernetes v1.35.5 控制面组件配合 KWOK 模拟节点与 Pod 生命周期（每节点 20 Pod，每 100 节点 1 个 Namespace + 1 个 2,000 副本 Deployment）：

- **阶段流程**：两波扩容（Deploy，前 10% 按 `500 pod/s`、后 90% 按 `2,250 pod/s` 下发）→ 稳态静置（Steady）→ 并发滚动更新（Rollout，超大规模场次选取 40% Deployment、最多 30 个并发滚动，单轮替换 32 万–40 万 Pod）。
- **达标门槛**（沿用 SIG-Scalability 300s 滑动窗口口径）：
  - 非 `LIST` 动词（`POST` / `PATCH` / `PUT` / `DELETE` / `GET`）300s 滑窗 P99 全程 `< 1s`；
  - `LIST` 300s 滑窗 P99 全程 `< 30s`；
  - 业务对象全程零 HTTP `5xx` / `429`。

---

## 2. 裸 KV 混合读写基准（etcd benchmark）

工作负载为 **20% 线性点读 + 80% 单键无条件事务写**，数据集 20 万个 64 B 键均匀随机访问，覆盖 `256 B–32 KiB` 共 7 档对象尺寸与 `500/100` 至 `4,000/800`（并发/连接）共 4 档并发。KubeFoundation 配置 `client_threads = 4`、100 万条 `commit_hints` 与 `1 GiB value_cache`。每档重复 3 次（预热 30s、测试 60s），取中位数。

- **可靠性差异**：KubeFoundation 全部 84 场近 **1 亿次请求 0 错误**；同并发梯度下 etcd 累计失败 403 万次（总错误率 4.25%），其中 96.9% 为 `etcdserver: too many requests`（未应用 Raft 日志积压超 5,000 条触发拒写保护）。
- **零错误峰值 QPS**：剔除 etcd 报错并发点后，KubeFoundation 在全部 7 档均持平或高于 etcd，其中 `256 B–2 KiB` 领先 **18%–31%**，`32 KiB` 领先 **12%**。

| Value 大小 | KF 零错误峰值 QPS | etcd 零错误峰值 QPS | etcd 含错峰值 QPS | 零错误峰值比 |
| --- | --- | --- | --- | --- |
| `256 B` | 34,612 | 29,439 | 39,684 | **1.18x** |
| `1 KiB` | 33,043 | 25,589 | 34,354 | **1.29x** |
| `2 KiB` | 26,943 | 20,583 | 22,645 | **1.31x** |
| `4 KiB` | 19,810 | 18,868 | 21,276 | **1.05x** |
| `8 KiB` | 14,504 | 14,439 | 16,066 | **1.00x** |
| `16 KiB` | 11,693 | 11,097 | 12,258 | **1.05x** |
| `32 KiB` | 6,620 | 5,906 | 7,448 | **1.12x** |

![裸 KV 混合读写峰值吞吐对比](../assets/benchmark-kv-peak-qps.png)

**核心瓶颈与机制差异**：

- **读写异步解耦**：etcd 线性读（ReadIndex）须等待本地 bbolt 应用完积压的写提案，高并发写积压会直接拖垮读延迟；FoundationDB 将前台 TLog 顺序落盘与后台 Storage Server Redwood B-Tree 异步刷盘拆开，高并发读不会受后台刷盘队列阻塞，同并发下大对象读 P99 不到 etcd 的一半（如 `16 KiB @ 2,000` 并发：`212 ms` vs `581 ms`）。
- **小对象瓶颈在 FDB 客户端线程**：`256 B–1 KiB` 下 4 个 `client_threads` 繁忙度达 `93.5%–99.6%`（万兆网卡仅用约 10%），进一步扩吞吐可调大 `[fdb].client_threads`。
- **大对象瓶颈在底层盘写带宽**：`4–32 KiB` 下 3 块 NVMe 写队列触顶，FDB Ratekeeper 主动限流；横向增加 FDB 存储节点与磁盘即可线性扩展写带宽。

---

## 3. 大规模 Kubernetes 控制面压测

### 3.1 达标规模对照与极限汇总

与同硬件（3 节点本地 NVMe）原生 etcd v3.6.5 在相同 Deploy + Rollout 流程下的达标上限对比：

| Pod 额外注解负载 | 原生 etcd v3.6.5 上限 | KubeFoundation 已验证上限 | 规模倍数 |
| --- | --- | --- | --- |
| `4 KiB`（完整 Pod ~6.6 KiB） | 2,000 节点 / 40k Pod | **50,000 节点 / 1,000k Pod** | **25x** |
| `20 KiB`（完整 Pod ~22.6 KiB） | `< 2,000` 节点（滚动未达标） | **40,000 节点 / 800k Pod** | **> 20x** |

![K8s 控制面最大承载规模对比](../assets/benchmark-k8s-scale.png)

三档代表性极限场次在 Deploy–Rollout 压测窗口内的核心读数（全部零 5xx / 429）：

| 规模 · 负载 | 压测耗时 | Lease 续租 (req/s) | 最高 req/s (5s) | 300s 最慢非 LIST | 300s LIST | KF CPU 均值 | KF RSS 峰值 | FDB 线程繁忙度峰 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `50,000 · 4 KiB` | 9h 35m | 4,885 | 11,529 | `DELETE` 496 ms | 3,970 ms | 5.6 核 | 15.3 GiB | 0.55 |
| `40,000 · 20 KiB` | 7h 23m | 3,912 | 8,574 | `PATCH` 613 ms | 2,985 ms | 6.1 核 | 35.8 GiB | 0.57 |
| `6,000 · 50 KiB`（第二波 `900 pod/s`） | 56m | 587 | 3,528 | `DELETE` 709 ms | 772 ms | 2.9 核 | 23.7 GiB | 0.56 |

### 3.2 延迟拆解、Watch 表现与新瓶颈转移

![50k·4 KiB 与 40k·20 KiB 前台读写事务 P99 对比](../assets/benchmark-k8s-tx-p99.png)

- **存储事务仅占端到端延迟三到四成**：`50k·4 KiB` 与 `40k·20 KiB` 两场测试中，KubeFoundation 服务端内部 `range` P99 均值均为 `79 ms`（峰 `107–132 ms`），写入 `txn_cas` P99 均值为 `109–121 ms`（峰 `209–218 ms`）；端到端 `496–613 ms` 的其余耗时主要来自 `kube-apiserver` 的 APF 排队（峰 `61–98 ms`）、gRPC 序列化与准入/多阶段删除链路。
- **Watch 定序推送平稳**：两场合计近 17 小时压测窗口内（每秒发布 3,700–4,000 条、峰值 6,588 条），Watch 发布 P99 均值分别为 `37.9 ms` 与 `32.8 ms`（扩容峰值 `183–189 ms`），`watch_barrier` 异常恢复触发次数全程为 **0**。
- **缓存与 FDB 读穿透**：`value_cache` 命中率均达 **99.99%**，两场全周期（约 11.5h / 9.4h）累计仅从 FDB 读取 `65.9 GiB` / `51.6 GiB`，FDB Ratekeeper 全程未触发饱和限流。
- **扩展瓶颈已移出存储层**：
  - `4 KiB / 20 KiB` 超大规模下，`kube-scheduler` 绑定速率峰值仅 `123–138 ops/s`，且 `40k·20 KiB` 下单机 KCM 与 Scheduler RSS 分别达 `44.3 GiB` 与 `44.1 GiB`（均高于 KubeFoundation 自身的 `35.8 GiB`），瓶颈已转移至 K8s 控制面组件的处理速率与单机内存。
  - `50 KiB` 超大对象（完整 Pod ~52.6 KiB）在按原速 `2,250 pod/s` 压测 `4,000` 节点时，`kube-apiserver` 向多台下游 Watch 客户端扇出叠加写流量，单口万兆网卡发送方向逼近 `1,000 MB/s`（瞬时撞上 `1,250 MB/s` 线速上限），而同期 KubeFoundation CPU 均值仅 `2.6` 核、FDB 线程繁忙度峰 `0.36`。

---

## 4. 缓存消融实验

消融实验统一在 **6,000 节点 / 12 万个 20 KiB Pod**（100% 全量滚动更新，活跃工作集约 `2.6 GiB`）规模上执行，验证前端 `commit_hints`、`value_cache` 与后端 FDB Redwood `storage_cache` 的真实收益。

### 4.1 前端 `commit_hints` 与 `value_cache`

固定后端 6 个 FDB 存储进程各配 `4 GiB storage_cache`，逐步打开前端缓存（“FDB 累计读取量”指穿透前端缓存回源到 FDB 的读总量）：

| 配置档位 | `commit_hints` | `value_cache` | `value_cache` 命中率 | `commit_hints` 预取命中 | FDB 累计读取量 | 5s API P99 (Deploy / Rollout) | `txn_cas` P99 中位 / 峰 (5s) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 全关闭 | 关闭 | 关闭 | 0.00% | 46 | 66.9 GiB | 379 / 333 ms | 40.0 / 127.6 ms |
| 仅 `commit_hints` | 50 万条 | 关闭 | 0.14% | 4.42M (99.99%) | 66.9 GiB | 306 / 332 ms | 40.6 / 96.3 ms |
| `value_cache 256 MiB` | 50 万条 | 256 MiB | 80.18% | 1.19M (100%) | 39.5 GiB | 322 / 349 ms | 38.9 / 98.8 ms |
| `value_cache 1 GiB` | 50 万条 | 1 GiB | 88.67% | 0.70M (100%) | 27.1 GiB | 318 / 399 ms | 38.4 / 94.0 ms |
| `value_cache 4 GiB` | 50 万条 | 4 GiB | 99.98% | 0 | **1.77 GiB** | 317 / 373 ms | 35.4 / 97.5 ms |

![前端缓存消融：txn_cas 回源读速率对比](../assets/benchmark-ablation-kf-cache.png)

- **`commit_hints`（低成本降尾延迟）**：不减少 FDB 读取总量，但将无值缓存时的“读索引 → 读值”两跳串行合并为 **1 RTT 并发预取**，将 `txn_cas` 5s 峰值从 `127.6 ms` 压至 `96.3 ms`，扩容期 `> 100 ms` 慢写减少 **56.9%**，仅占数十 MiB 内存，建议常驻。
- **`value_cache`（核心省带宽与加速 LIST）**：仅配工作集 10%（`256 MiB`）即可拦截高频旧值读、减少 41% 回源读；覆盖全量活跃集（`4 GiB`）后，回源读从 `66.9 GiB` 降至 `1.77 GiB`（**减少 97.4%**），服务端分页 `LIST` 扫描 P99 从 `953 ms` 压至 `225 ms`（均值 `76.8 ms → 14.8 ms`），FDB 客户端线程繁忙度峰从 `0.61` 降至 `0.48`。

### 4.2 后端 FDB Redwood `storage_cache`

固定前端 `4 GiB value_cache`，将 6 个 FDB 存储进程的单进程 `storage_cache` 从 `256 MiB` 递增至 `2 GiB`：

| 单进程 `storage_cache` | L1 写提交命中率 | 6 进程累计写盘页 | 6 进程累计读盘页 | 三盘读 IOPS 均值 / 峰值 | 整场 `txn_cas` P99 | 整场 `compact_reclaim` P99 |
| --- | --- | --- | --- | --- | --- | --- |
| `256 MiB` | 68.3% | 49.3M | 36.7M | 12.1k / 59.1k | 50.6 ms | 216.0 ms |
| `512 MiB` | 87.7% | 49.9M | 24.9M | 7.4k / 38.5k | 44.5 ms | 151.9 ms |
| `1 GiB` | 93.5% | 49.6M | 17.6M | 5.4k / 30.8k | 49.8 ms | 121.0 ms |
| `2 GiB` | 96.1% | 49.1M | 13.8M | 4.2k / 29.5k | 50.2 ms | 99.2 ms |

![后端 FDB Redwood storage_cache 消融对比](../assets/benchmark-ablation-fdb-cache.png)

- **优先喂饱前端缓存，后端按写热页精配**：当读流量被前端 `value_cache` 接管后，后端 `storage_cache` 主要用于减少 Redwood B-Tree 异步落盘的“先读后改”随机读盘放大与加速后台历史回收（`compact_reclaim`）。从 `256 MiB` 增至 `1–2 GiB`，累计读盘页减少超六成，而 6 存储进程合计页缓存从默认 `24 GiB` 降至 `6–12 GiB`（实际 RSS 省掉一半以上）。
- **同盘部署安全底线**：TLog 与 Storage Server 共用单盘 NVMe 时，不可将 `storage_cache` 压至 `256 MiB` 级别，否则 `59.1k IOPS` 的后台随机读会争抢 TLog fsync 队列并触发 `TLogQueueCommitSlow`。具体生产配比公式见 [operations.md#5-容量规划与缓存调优](operations.md#5-容量规划与缓存调优)。
