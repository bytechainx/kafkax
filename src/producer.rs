//! Kafka 生产者：等待 broker 确认，并受投递超时与关闭信号约束。
//!
// [INPUT]: 依赖 `KafkaPool` 和生产者子模块。
// [OUTPUT]: 定义 `KafkaProducer` 句柄。
// [POS]: 生产者门面，保留共享连接池并组织各发布路径。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::connection::KafkaPool;

mod auto_batch;
mod batch;
mod delivery;
mod publish;
mod wire;

const TRACING_TARGET: &str = module_path!();

/// 可克隆的 producer 句柄（共享底层连接池）。
#[derive(Clone, Debug)]
pub struct KafkaProducer {
    pub(crate) pool: KafkaPool,
}

#[cfg(test)]
mod tests;
