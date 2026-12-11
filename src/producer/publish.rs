//! `publish` 子模块。

// [INPUT]: 依赖连接池、攒批、投递确认和记录转换。
// [OUTPUT]: 实现单条发布及其便捷入口。
// [POS]: 按连接池配置选择逐条投递或自动攒批。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use bytes::Bytes;
use chrono::Utc;

use crate::connection::KafkaPool;
use crate::error::{KafkaError, KafkaResult};
use crate::error_map::map_kafka_error;
use crate::message::{Delivery, PublishRecord, RecordTimestampNs};

use super::auto_batch::publish_batched;
use super::delivery::{apply_limited_produce_outcome, limited_produce_await, record_if_closed};
use super::wire::{build_wire_record, validate_publish_topic};
use super::{KafkaProducer, TRACING_TARGET};

impl KafkaProducer {
    /// 发布一条完整记录（topic / 分区 / payload / key / headers）并等待 broker 确认。
    ///
    /// 等待时间受 [`KafkaConfig::delivery_timeout`](crate::KafkaConfig::delivery_timeout)
    /// 约束；连接池关闭会立即取消在途 produce。
    ///
    /// # Errors
    ///
    /// topic 为空、partition 为负、连接池已关闭、投递超时或 broker 返回错误。
    pub async fn publish(&self, record: PublishRecord) -> KafkaResult<Delivery> {
        self.pool
            .ensure_open()
            .map_err(|error| record_if_closed(&self.pool, error))?;
        validate_publish_topic(&record.topic)?;
        if record.partition < 0 {
            return Err(KafkaError::Config("partition 不能为负".into()));
        }
        // 自动攒批开启时走池级攒批路径：记录先入队，由达到阈值或等待
        // 超时的调用方统一排空提交，语义与 `publish_batch` 的分组 produce 一致。
        if let Some(batcher) = self.pool.batch_state() {
            return publish_batched(&self.pool, record, batcher).await;
        }
        let client = match self
            .pool
            .partition_client(&record.topic, record.partition)
            .await
        {
            Ok(client) => client,
            Err(error) => return Err(record_if_closed(&self.pool, error)),
        };
        let _operation = self
            .pool
            .start_operation()
            .map_err(|error| record_if_closed(&self.pool, error))?;
        let shutdown = self.pool.shutdown_receiver();
        let wire = build_wire_record(&record, Utc::now())?;
        let delivery_timeout = self.pool.config().delivery_timeout;
        let outcome = limited_produce_await(shutdown, delivery_timeout, || async {
            client.produce(vec![wire], KafkaPool::compression()).await
        })
        .await;
        let delivery =
            apply_limited_produce_outcome(&self.pool, record.partition, outcome, |error| {
                map_kafka_error("kafkax produce", error)
            })?;
        tracing::debug!(
            target: TRACING_TARGET,
            topic = %record.topic,
            partition = delivery.partition,
            offset = delivery.offset,
            "kafkax produce 成功"
        );
        Ok(delivery)
    }
}

impl KafkaProducer {
    /// 仅 payload 发布到指定分区。
    ///
    /// # Errors
    ///
    /// 与 [`KafkaProducer::publish`] 相同。
    pub async fn publish_to_partition(
        &self,
        topic: &str,
        partition: i32,
        payload: Bytes,
    ) -> KafkaResult<Delivery> {
        self.publish(PublishRecord::payload(topic, partition, payload))
            .await
    }

    /// 带 key 发布到指定分区（可用 [`partition_for_key`](crate::partition_for_key) 选分区）。
    ///
    /// # Errors
    ///
    /// 与 [`KafkaProducer::publish`] 相同。
    pub async fn publish_with_key(
        &self,
        topic: &str,
        partition: i32,
        key: Bytes,
        payload: Bytes,
    ) -> KafkaResult<Delivery> {
        self.publish(PublishRecord::payload(topic, partition, payload).with_key(key))
            .await
    }

    /// 携带显式 [`RecordTimestampNs`] 发布记录并等待 broker 确认。
    ///
    /// 将精确毫秒（`timestamp.to_millis_floor()`，整毫秒时等价 `to_millis_exact()`）写入
    /// Kafka record `timestamp`；当 `include_ns_header` 为 `true` 时，同时在 headers 中
    /// 附带 [`HEADER_RECORD_TIMESTAMP_NS`](crate::HEADER_RECORD_TIMESTAMP_NS) 完整纳秒字符串。
    ///
    /// # Errors
    ///
    /// 与 [`KafkaProducer::publish`] 相同。
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "既有公开 API 签名保持向后兼容"
    )]
    pub async fn publish_with_timestamp(
        &self,
        record: PublishRecord,
        timestamp: RecordTimestampNs,
        include_ns_header: bool,
    ) -> KafkaResult<Delivery> {
        self.publish(record.with_timestamp_ns(timestamp, include_ns_header))
            .await
    }
}
