//! Kafka 消费者：按 **显式分区 + 起始 offset** 流式读取。
//!
//! 这里**没有** consumer group / rebalance：调用方用 [`ConsumerConfig::assign`] 指定分区，
//! 用 [`ConsumerConfig::with_start_offset`] 指定起始位点（通常来自
//! [`OffsetCommitStore::committed`](crate::OffsetCommitStore::committed)）。

use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use rskafka::client::consumer::{StartOffset, StreamConsumerBuilder};
use tokio::sync::mpsc;

use crate::connection::KafkaPool;
use crate::error::{KafkaError, KafkaResult};
use crate::error_map::map_kafka_error;
use crate::lifecycle::{send_or_shutdown, wait_for_shutdown};
use crate::message::KafkaMessage;

/// 消费缓冲队列容量（固定值；慢消费者通过等待施加背压）。
const CONSUMER_BUFFER_CAPACITY: usize = 64;

/// 消费配置。
#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    /// topic。
    pub topic: String,
    /// 分区（本库按分区消费，不参与 group 分配）。
    pub partition: i32,
    /// 未指定 `start_offset` 时：`true` 从最早开始，`false` 从最新开始。
    pub from_beginning: bool,
    /// 显式起始 offset（等价 `StartOffset::At`），优先于 `from_beginning`。
    pub start_offset: Option<i64>,
}

impl ConsumerConfig {
    /// 订阅 topic 的分区 0，从最早开始。
    pub fn subscribe(topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            partition: 0,
            from_beginning: true,
            start_offset: None,
        }
    }

    /// 显式指定 topic 与分区，从最早开始。
    pub fn assign(topic: impl Into<String>, partition: i32) -> Self {
        Self {
            topic: topic.into(),
            partition,
            from_beginning: true,
            start_offset: None,
        }
    }

    /// 指定显式起始 offset（覆盖 `from_beginning`）。
    #[must_use]
    pub fn with_start_offset(mut self, offset: i64) -> Self {
        self.start_offset = Some(offset);
        self.from_beginning = false;
        self
    }

    /// 解析为 `rskafka` 的 [`StartOffset`]。
    #[must_use]
    pub fn resolve_start_offset(&self) -> StartOffset {
        if let Some(offset) = self.start_offset {
            StartOffset::At(offset)
        } else if self.from_beginning {
            StartOffset::Earliest
        } else {
            StartOffset::Latest
        }
    }
}

/// 分区消费会话；`Drop` 会终止后台拉取任务。
pub struct KafkaConsumer {
    rx: mpsc::Receiver<KafkaResult<KafkaMessage>>,
    pool: KafkaPool,
    task: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for KafkaConsumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConsumer")
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

impl KafkaConsumer {
    /// 建立分区消费会话（仅供 [`KafkaPool::consumer`] 调用）。
    pub(crate) async fn connect(pool: KafkaPool, config: ConsumerConfig) -> KafkaResult<Self> {
        validate_consumer_config(&config)?;
        let client = pool
            .partition_client(&config.topic, config.partition)
            .await?;
        let start = config.resolve_start_offset();
        let mut stream = StreamConsumerBuilder::new(client, start).build();
        let (tx, rx) = mpsc::channel(CONSUMER_BUFFER_CAPACITY);
        let topic = config.topic.clone();
        let partition = config.partition;
        let operation = pool.start_operation()?;
        let mut shutdown = pool.shutdown_receiver();
        let task = tokio::spawn(async move {
            let _operation = operation;
            loop {
                let item = tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut shutdown) => break,
                    item = stream.next() => item,
                };
                let Some(item) = item else {
                    break;
                };
                let output = match item {
                    Ok((record_offset, _high_watermark)) => {
                        let record = record_offset.record;
                        let headers = record
                            .headers
                            .into_iter()
                            .map(|(k, v)| (k, Bytes::from(v)))
                            .collect();
                        Ok(KafkaMessage {
                            topic: topic.clone(),
                            partition,
                            offset: record_offset.offset,
                            // `value` 为 `None` 即 Kafka tombstone：如实保留为 `None`，
                            // 不能折叠成空串——那样调用方无法区分它与零长 value。
                            payload: record.value.map(Bytes::from),
                            key: record.key.map(Bytes::from),
                            headers,
                            timestamp: Some(record.timestamp),
                        })
                    }
                    Err(error) => Err(map_kafka_error("kafkax fetch", error)),
                };
                let terminal_error = output.is_err();
                if !send_or_shutdown(&tx, output, &mut shutdown).await || terminal_error {
                    break;
                }
            }
        });
        Ok(Self { rx, pool, task })
    }

    /// 取下一条消息；流结束或连接池关闭时返回 `None`。
    pub async fn recv(&mut self) -> Option<KafkaResult<KafkaMessage>> {
        if let Err(error) = self.pool.ensure_open() {
            return Some(Err(error));
        }
        self.rx.recv().await
    }

    /// 批量接收：最多取 `max` 条消息。首条消息等待至多 `timeout`；
    /// 拿到首条后立即排空当前已缓冲的消息（不再等待），因此单次调用
    /// 通常返回「首条 + 缓冲余量」，条数可能小于 `max`。
    ///
    /// 适合回读/校验等吞吐敏感路径：一次调用摊薄接收开销，底层 fetch
    /// 批次仍由 broker 侧 `fetch.max.bytes` 决定。
    ///
    /// # Errors
    ///
    /// `max == 0` 返回 [`KafkaError::Config`]；超时返回**空 `Vec`**
    /// （区别于 [`recv_timeout`](Self::recv_timeout) 的 `Timeout` 错误，
    /// 便于循环驱动）；拉取流失败返回底层映射错误，此时已取到的消息
    /// 一并丢弃。
    pub async fn recv_batch(
        &mut self,
        max: usize,
        timeout: Duration,
    ) -> KafkaResult<Vec<KafkaMessage>> {
        if max == 0 {
            return Err(KafkaError::Config("recv_batch max 不能为 0".into()));
        }
        self.pool.ensure_open()?;
        let mut out = Vec::with_capacity(max.min(CONSUMER_BUFFER_CAPACITY));
        match self.recv_timeout(timeout).await {
            Ok(Some(message)) => out.push(message),
            Ok(None) | Err(KafkaError::Timeout(_)) => return Ok(out),
            Err(error) => return Err(error),
        }
        while out.len() < max {
            match self.rx.try_recv() {
                Ok(Ok(message)) => out.push(message),
                Ok(Err(error)) => return Err(error),
                Err(_) => break,
            }
        }
        Ok(out)
    }

    /// 带超时接收。
    ///
    /// # Errors
    ///
    /// 超时返回 [`KafkaError::Timeout`]；拉取失败返回底层映射错误。
    pub async fn recv_timeout(&mut self, timeout: Duration) -> KafkaResult<Option<KafkaMessage>> {
        self.pool.ensure_open()?;
        match tokio::time::timeout(timeout, self.rx.recv()).await {
            Ok(Some(Ok(message))) => Ok(Some(message)),
            Ok(Some(Err(error))) => Err(error),
            Ok(None) => Ok(None),
            Err(_) => Err(KafkaError::Timeout("consumer recv 超时".into())),
        }
    }
}

impl Drop for KafkaConsumer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// 在发起 broker I/O 前校验消费配置形状（fail-closed）。
pub(crate) fn validate_consumer_config(config: &ConsumerConfig) -> KafkaResult<()> {
    if config.topic.trim().is_empty() {
        return Err(KafkaError::Config("consumer topic 不能为空".into()));
    }
    if config.partition < 0 {
        return Err(KafkaError::Config("consumer partition 不能为负".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_offset_matrix() {
        let mut config = ConsumerConfig::subscribe("t");
        assert!(matches!(
            config.resolve_start_offset(),
            StartOffset::Earliest
        ));
        config.from_beginning = false;
        assert!(matches!(config.resolve_start_offset(), StartOffset::Latest));
        config.start_offset = Some(12);
        assert!(matches!(config.resolve_start_offset(), StartOffset::At(12)));

        let assigned = ConsumerConfig::assign("t", 1).with_start_offset(5);
        assert_eq!(assigned.partition, 1);
        assert!(!assigned.from_beginning);
        assert!(matches!(
            assigned.resolve_start_offset(),
            StartOffset::At(5)
        ));
    }

    #[test]
    fn consumer_buffer_is_intentionally_bounded() {
        assert_eq!(CONSUMER_BUFFER_CAPACITY, 64);
    }

    #[tokio::test]
    async fn recv_batch_rejects_zero_max() {
        let pool = KafkaPool::new(crate::config::KafkaConfig::default()).expect("配置合法");
        // 不建立真实消费会话即可验证入参校验：max==0 在 ensure_open 前拒绝。
        let mut consumer = KafkaConsumer {
            rx: mpsc::channel(1).1,
            pool,
            task: tokio::spawn(async {}),
        };
        assert!(matches!(
            consumer.recv_batch(0, Duration::from_millis(1)).await,
            Err(KafkaError::Config(_))
        ));
    }

    #[test]
    fn validation_rejects_bad_shape_before_broker_io() {
        assert!(validate_consumer_config(&ConsumerConfig::subscribe("  ")).is_err());
        assert!(validate_consumer_config(&ConsumerConfig::assign("t", -1)).is_err());
        validate_consumer_config(&ConsumerConfig::assign("orders", 0)).expect("形状合法");
    }
}
