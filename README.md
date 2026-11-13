# KubeFoundation

基于 FoundationDB 的 etcd KV 协议子集实现（Rust）。

一个 Cargo workspace，包含三个顶级 crate 目录：

- `kubefoundation-proto`：协议消息与服务定义。
- `kubefoundation-core`：FDB 事务、MVCC、单键 CAS、Range/Count 和逻辑压缩；写入直接操作事务，读取复用 FDB 缓冲。
- `kubefoundation`：二进制入口，负责配置、`Store::open` 装配、gRPC 服务与生命周期。