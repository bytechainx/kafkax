# kafkax

纯 Rust 的 Apache Kafka 适配库，提供连接池、生产者、消费者和 offset 持久化。

- 技术栈为 Rust 2021（MSRV 1.88）、`rskafka` 0.6 和 `tokio` 1。
- `src/` 提供连接、消息投递、消费和 offset 存储。生产者实现见 [模块地图](src/producer/CLAUDE.md)。
- `tests/` 覆盖公共 API、离线路径和 Kafka 集成场景。`benches/` 存放热路径基准。
- `Cargo.toml` 定义依赖、Lint 和基准入口。`docs/` 存放 API 与验收标准。
- [AGENTS.md](AGENTS.md) 列出源码入口与开发约定。
