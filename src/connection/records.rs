//! [`KafkaPool`] 的记录维护面：分区记录删除（DeleteRecords）。
//!
//! 从门面 `connection.rs` 下沉（`MR-STRUCT-007` 腾余量）。本模块只承载
//! `delete_records` 一个公开入口；分区客户端的获取与超时约束复用
//! [`super::runtime`] 的 `partition_client`。

use super::*;

impl KafkaPool {
    /// 删除指定分区中 offset 严格小于 `offset` 的记录。
    ///
    /// 语义等价于前缀截断：抬升该分区 low watermark，被删记录不再可读，
    /// 但 offset 不会被复用。底层为 Kafka DeleteRecords API（`rskafka`
    /// `PartitionClient::delete_records`），仅 Apache Kafka 支持，
    /// Redpanda 等兼容实现可能拒绝。
    ///
    /// # Errors
    ///
    /// topic 为空、partition 为负、offset 为负、连接池已关闭、
    /// 超时或 broker 拒绝。
    pub async fn delete_records(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> KafkaResult<()> {
        if topic.trim().is_empty() {
            return Err(KafkaError::Config("topic 不能为空".into()));
        }
        if partition < 0 {
            return Err(KafkaError::Config("partition 不能为负".into()));
        }
        if offset < 0 {
            return Err(KafkaError::Config("offset 不能为负".into()));
        }
        let client = self.partition_client(topic, partition).await?;
        let mut shutdown = self.shutdown_receiver();
        let result = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => {
                return Err(KafkaError::Closed("delete_records 因连接池关闭而取消".into()));
            }
            result = tokio::time::timeout(
                self.inner.config.operation_timeout,
                client.delete_records(offset, 5_000),
            ) => result,
        };
        match result {
            Err(_) => Err(KafkaError::Timeout("delete_records 超时".into())),
            Ok(Err(error)) => Err(map_kafka_error("kafkax delete_records", error)),
            Ok(Ok(())) => {
                self.record_records_deleted();
                Ok(())
            }
        }
    }
}
