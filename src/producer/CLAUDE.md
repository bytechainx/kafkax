# producer 模块

上级地图见 [kafkax](../../CLAUDE.md)。`../producer.rs` 定义共享连接池的 `KafkaProducer` 句柄。

- `publish.rs` 提供单条发布入口与便捷方法，按池配置分流到自动攒批。
- `batch.rs` 按 topic 和 partition 提交显式批量，按输入顺序返回投递回执。
- `auto_batch.rs` 使用池级队列攒批，按分区提交并向等待方逐条发送回执。
- `delivery.rs` 协调关闭信号、投递超时和 broker 确认，更新连接池统计。
- `wire.rs` 校验 topic 并将发布记录转换为 `rskafka` 记录。
- `tests.rs` 覆盖发布校验、关闭取消、投递统计和记录编码。

[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
