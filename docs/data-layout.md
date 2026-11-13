# 当前数据布局

本文描述当前 Rust 实现中的 FoundationDB 数据布局，不把历史迁移方案中的规划项当作已实现功能。当前 `schema = 2`。

## 1. 根子空间与编码约定

应用以配置的 `cluster_id`（u64）构造根子空间，其前缀就是该整数的 Tuple 编码；所有逻辑子空间都建立在该前缀下。生产入口与测试都只用 `cluster_id` 隔离，不使用 Directory Layer。

`cluster_id` 不是直接拼接在数据 key 前面的字符串。下文使用：

```text
P + tuple(...)
```

表示根子空间前缀与 FoundationDB Tuple 编码结果连接后的物理 key。

- 业务 key 是字节串，按 Tuple 的 byte-string 类型编码；例如 Kubernetes 的 `/registry/pods/default/web-0`。
- `resource`、元数据名称使用 Tuple 字符串类型。
- 子空间编号、bucket、chunk 使用 Tuple 整数类型，不是固定宽度小端整数。
- L、V 头部和 C 记录使用 bincode 的小端、固定整数宽度编码，无结构体对齐填充；布尔值占 1 字节。
- 元数据中的普通数值与计数器使用 8 字节小端整数。
- `CommitVersion` 内部保留 FoundationDB 的 10 字节原始事务版本；其内部数值为大端编码，不随 bincode 改成小端。

## 2. 键空间总览

| 名称 | 物理 key | value | 职责 |
|---|---|---|---|
| L：最新状态 | `P + tuple(1, key:bytes)` | `LRecord` | 每个业务 key 的最新元数据及版本指针，包括删除墓碑 |
| V：历史值 | `P + tuple(2, key:bytes, versionstamp, chunk:int)` | chunk 0 为 `VHeader`，chunk 1..n 为 payload | 按业务 key、提交版本、分块号保存值与历史 |
| C：变更记录 | `P + tuple(3, bucket:int, versionstamp)` | `CRecord` | 保存操作类型、业务 key 和前一版本指针 |
| Counter：资源计数 | `P + tuple(4, 4, resource:string)` | `i64 LE` | 当前存活对象的计数 |
| M：元数据 | `P + tuple(5, name:string)` | i64 LE | 保存 schema、revision 基准与压缩水位 |

Counter key 中两个连续的 `4` 分别是子空间编号 `SUB_COUNTER` 和计数类别 `COUNTER_KIND`，不是笔误。

这些是同一根子空间中的逻辑子空间，不是独立数据库或不同的 FDB 存储集群。

## 3. 版本号：CommitVersion 与 revision

`CommitVersion` 为 10 字节：

| 字节区间 | 含义 | 编码 |
|---|---|---|
| `[0, 8)` | FDB commit version，代码中为 `cv` | 大端 |
| `[8, 10)` | 同一 commit version 下的事务 batch 顺序值 | 大端 `u16` |

对外的 etcd revision 通过根子空间初始化时记录的 `M/base` 映射：

```text
revision = ((cv - base) << 16) | batch
```

反向映射：

```text
cv    = base + (revision >> 16)
batch = revision 的低 16 位
```

读事务只有 read version `rv`，没有对应写事务的 batch，因此使用：

```text
read_upper(rv) = ((rv - base) << 16) | 0xFFFF
```

`rv == base` 时结果为 `65535`。读响应的 revision 表示该 read version 对应的可见上界，不要求恰好存在一次写入拥有这个 revision。

V、C 的 Tuple versionstamp 是 **12 字节内容**：10 字节事务版本加 2 字节 user version；当前 user version 固定为 `0`。L 中的 `mod_commit` 只保存前 10 字节。Tuple 自身还包含类型编码，不能将 Tuple versionstamp 与裸 `CommitVersion` 混用。

## 4. L：最新状态索引

每个业务 key 对应一个 L 记录。L 不保存业务 value，而是通过 `mod_commit` 指向对应的 V 版本。

### LRecord：56 字节

以下偏移均为左闭右开区间：

| 字节区间 | 字段 | 类型 | 含义 |
|---|---|---|---|
| `[0, 1)` | `tombstone` | bool | 是否已删除 |
| `[1, 2)` | `create_self` | bool | 创建 revision 是否等于本记录的修改 revision |
| `[2, 12)` | `mod_commit` | 10 字节 | 最新修改的 FDB 事务版本 |
| `[12, 20)` | `create_rev` | i64 | 非 `create_self` 时使用的创建 revision |
| `[20, 28)` | `version` | i64 | 当前这一轮创建后的修改次数 |
| `[28, 36)` | `lease` | i64 | 当前写入固定为 0 |
| `[36, 52)` | `req_id` | 16 字节 | 当前修改的请求标识 |
| `[52, 56)` | `raw_len` | u32 | 原始业务 value 长度 |

首次创建或删除后重建时，`create_self = true`、`create_rev = 0`、`version = 1`。返回给客户端的创建 revision 根据本次提交版本计算，避免提交前预先获得 revision。

更新存活对象时，保留原创建 revision，`version` 加一，`create_self = false`。

删除后 L 仍保留，设置 `tombstone = true`、`version = 0`、`raw_len = 0`。墓碑用于标识当前不存在，并允许历史查询继续定位该 key。

### 写入时的 versionstamp 替换

L 使用 FDB `SetVersionstampedValue` 写入。提交前，`mod_commit` 为 10 个 `0xFF`；mutation 参数尾部追加 4 字节小端偏移值 `2`。

因此 mutation 参数为 60 字节，但 **实际存储的 L value 仍为 56 字节**。尾部偏移属于 FDB mutation 参数，不是持久化记录的一部分。

## 5. V：历史值与分块

同一个业务 key 的所有版本保存在其 V 子空间中；一个版本的 chunk 编号从 `0` 开始。

```text
chunks = ceil(raw_len / 1024)
chunk 0 = VHeader
chunk n = 第 n 段 payload，n >= 1
```

chunk 0 只存 47 字节头部；每个数据 chunk 承载最多 1024 字节业务 payload，**不是每个 FDB value 总共最多 1024 字节**。业务值按原始字节保存，当前不做压缩。

空 value 的 `chunks = 0`，只有 chunk 0、没有数据 chunk，其 `version >= 1`；不能仅根据 `raw_len = 0` 判定删除。

### VHeader：47 字节

| 字节区间 | 字段 | 类型 | 含义 |
|---|---|---|---|
| `[0, 2)` | `chunks` | u16 | 分块数量 |
| `[2, 6)` | `raw_len` | u32 | 原始业务 value 长度 |
| `[6, 7)` | `create_self` | bool | 创建 revision 是否取本版本的修改 revision |
| `[7, 15)` | `create_rev` | i64 | 非 `create_self` 时的创建 revision |
| `[15, 23)` | `version` | i64 | 对象修改次数；0 表示墓碑 |
| `[23, 31)` | `lease` | i64 | 当前固定为 0 |
| `[31, 47)` | `req_id` | 16 字节 | 写入该版本的请求标识 |

VHeader 不重复保存 `mod_commit`，修改版本从 V key 的 versionstamp 取得。

删除时也创建一个新的 V 版本：只有 chunk 0，头部中 `chunks = 0`、`raw_len = 0`、`version = 0`。旧版本的分块不被删除。

V 使用 `SetVersionstampedKey` 写入，同一事务内的所有 chunk 在提交时得到相同的 10 字节事务版本。

### 分块示例

首次写入一个 1500 字节的对象，会生成三个 V key：chunk 0 为 47 字节头部，chunk 1 为前 1024 字节 payload，chunk 2 为剩余 476 字节。L 记录指向该提交版本。

更新时生成另一组版本化 chunk，而不是覆盖原 V key；删除时再生成墓碑版本。L 始终只指向最新修改版本。

## 6. C：变更记录

变更分桶规则为：

```text
bucket = FNV-1a-32(key) % 128
```

FDB key 先按 bucket 排序，再按提交版本排序。因此 C 是 **128 条按版本有序的分桶序列**，不是一条直接按全局 revision 排列的序列。

### CRecord：20 字节头部加业务 key

| 字节区间 | 字段 | 类型 | 含义 |
|---|---|---|---|
| `[0, 1)` | `op` | u8 | 1 为 Put，2 为 Delete |
| `[1, 2)` | `prev_tombstone` | bool | 前一条 L 记录是否为墓碑 |
| `[2, 12)` | `prev_commit` | 10 字节 | 前一修改版本；无前一记录时为全零 |
| `[12, 20)` | key 长度 | u64 | bincode 字节串长度前缀，小端 |
| `[20, ...)` | `key` | bytes | 原始业务 key |

本次提交版本来自 C key；C value 不保存完整的新旧业务 value。必要时可结合 V key 及 `prev_commit` 定位值。

当前写路径已经产生 C 记录，但尚无消费这些记录的 Watch 服务；不能把 C 的存在等同于 Watch 已实现。

## 7. Counter：当前存活对象计数

每个资源种类对应一个计数 key：`P + tuple(4, 4, resource)`。

`resource_of` 从 `/registry/` 路径识别资源：普通资源取第一段，例如 `pods`；第一段含点号时取前两段，例如 `apps/deployments` 这类无点路径不会触发此规则，而 `/registry/apps.example.com/widgets/...` 对应 `apps.example.com/widgets`。

更新通过 FDB 原子 `Add` 与业务写入一起提交：

- 不存在或墓碑对象被 Put：加一。
- 已存活对象被 Put：不变。
- 已存活对象被 Delete：减一。
- compare 不匹配或 Delete 不存在对象：不变。

快速 Count 只适用于当前 revision、`count_only = true`、`limit = 0`，且范围精确覆盖一个资源根前缀。此时直接读取该资源的计数 key；key 不存在即 0。命名空间子范围、历史 Count 及其他不匹配的范围走 L/V 扫描。

计数器不是历史版本索引，不能用于历史 revision 的对象数量。

## 8. M：根级元数据

| 名称 | value 编码 | 含义 |
|---|---|---|
| `schema` | 8 字节 i64 LE | 当前为 2 |
| `base` | 8 字节 i64 LE | 初始化事务的 read version，revision 映射基准 |
| `compact_rev` | 8 字节 i64 LE | 逻辑压缩水位，初始化为 0 |
| `member_seq` | 8 字节 i64 LE | member ID 分配序列，初始化为 1 |

首次初始化在同一事务中写入 `base`、`schema`、`compact_rev` 与 `member_seq`。已有根子空间启动时校验 `schema`，并将 `member_seq` 加一作为本次 member ID。重启会分配新的 member ID，它不是按进程名称计算的固定 ID。

`base` 不随正常更新或 compact 改写；`cluster_id` 只用于构造根子空间，不单独持久化。当前没有 `buckets`、`state`、租约索引或 GC 游标等 M 字段；128 个 C bucket 是代码常量。

## 9. 一次写入涉及哪些数据

当前业务写入口是单 key CAS 事务：以 L 的 tracked read 执行 MOD/VERSION 比较，成功后在同一个 FDB 事务中完成：

1. 写入新版本的全部 V chunk。
2. 写入携带新提交版本的 L 记录。
3. 写入该 key 所属 bucket 的 C 记录。
4. 需要时原子调整 Counter。

这些更新一起提交，不存在“先写 L，再由异步任务补 V”的发布过程。compare 不匹配以及删除不存在的 key 不产生新的 L/V/C 写入。

`req_id` 同时写入 L 与 VHeader，作为这次写入的请求标识；当前不再据此做未知提交恢复：提交结果不明时 CAS 直接返回错误，由客户端决定是否重试。

这不是请求去重表：普通 CAS 调用生成新的请求 ID；客户端重新发起一次 RPC 不自动复用上次 ID。

## 10. 读取、墓碑与压缩

### 当前读与历史读

Range 先按业务 key 顺序扫描 L。若 L 的修改 revision 不晚于目标 revision，直接使用 L；否则在该 key 的 V 子空间中反向寻找不晚于目标 revision 的版本，再读取其 chunk 0 和剩余分块。

L 的墓碑不能直接用于排除所有历史结果：目标 revision 早于删除时，仍可能从 V 读取删除前的值。历史 VHeader 的 `version = 0` 则表示该目标时点对象不存在。

扫描每批读取最多 256 条 L，跨页固定逻辑读取 revision。value 从与选定版本对应的 V 分块重组，不取“当前 L 指向的值”来替代历史值。

### 当前只有逻辑 compact

compact 只推进 `M/compact_rev`，不物理删除 L、V、C。显式历史查询中，`revision < compact_rev` 报 Compacted；等于水位的 revision 仍允许读取。

因此，压缩后磁盘空间不会由这段逻辑直接回收；旧 V 版本、C 记录与 L 墓碑仍会保留。当前没有后台物理 GC。

## 11. 当前边界

- 记录中的 `lease` 已有位置，但写入及返回均为 0；非零 lease 请求不受支持。
- 记录没有独立 checksum 字段。
- `raw_len` 和 `chunks` 的编码宽度分别为 u32、u16；字段宽度不代表入口已经实现相应的大小上限校验。
- revision 使用有符号 i64 和 16 位 batch 映射；不能任意重设 `base` 后继续解释旧数据。
- 本文说明现有布局，不宣称兼容其他 schema，也不把当前编码视为无需迁移即可修改的临时内存格式。

## 实现依据

- [layout.rs](../kubefoundation-core/src/layout.rs)：子空间、key 构造、记录编码与哈希分桶。
- [rev.rs](../kubefoundation-core/src/rev.rs)：10 字节提交版本与 revision 映射。
- [value.rs](../kubefoundation-core/src/value.rs)：payload 分块与重组。
- [store.rs](../kubefoundation-core/src/store.rs)：bootstrap、M 元数据和请求标记。
- [store/txn.rs](../kubefoundation-core/src/store/txn.rs)：CAS、Put/Delete 与计数。
- [store/range.rs](../kubefoundation-core/src/store/range.rs)：当前/历史读取、分页、Count 快路径与扫描。
- [store/compact.rs](../kubefoundation-core/src/store/compact.rs)：逻辑压缩水位推进。
