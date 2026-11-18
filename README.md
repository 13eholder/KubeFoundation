# KubeFoundation

基于 FoundationDB 的 etcd KV 协议子集实现（Rust）。

一个 Cargo workspace，包含三个顶级 crate 目录：

- `kubefoundation-proto`：协议消息与服务定义。
- `kubefoundation-core`：FDB 事务、MVCC、单键 CAS、Range/Count、Watch 缓存、Lease 过期回收、物理压缩与单活选主。
- `kubefoundation`：二进制入口，负责配置、`ClusterSession` / `Backend` 装配、gRPC 服务、Admin HTTP 与生命周期管理。
