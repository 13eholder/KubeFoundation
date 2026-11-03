# KubeFoundation

KubeFoundation 的 Rust 最小项目骨架。

一个 Cargo workspace，包含三个顶级 crate 目录：

- `kubefoundation-proto`：协议消息与服务定义。
- `kubefoundation-core`：存储、MVCC、KV、Watch、租约与压缩逻辑。
- `kubefoundation`：二进制入口，负责后续配置、服务适配与装配。