//! [`KafkaPool`] 的分区水位查询与记录删除。

use rskafka::client::partition::OffsetAt;

use super::{map_kafka_error, wait_for_shutdown, KafkaError, KafkaPool, KafkaResult};

/// 分区的 offset 范围 `[earliest, latest)`。两端相等表示分区当前为空。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionWatermarks {
    /// 低水位，即分区中最早可读的 offset。
    pub earliest: i64,
    /// 高水位（`high_watermark` / `end_offset`），即下一条记录将写入的 offset。
    pub latest: i64,
}

impl PartitionWatermarks {
    pub(super) fn from_offsets(earliest: i64, latest: i64) -> KafkaResult<Self> {
        if earliest < 0 || earliest > latest {
            return Err(KafkaError::Backend(format!(
                "kafkax partition_watermarks 收到无效水位（earliest={earliest}, latest={latest}）"
            )));
        }
        Ok(Self { earliest, latest })
    }
}

impl KafkaPool {
    /// 查询指定分区的水位。调用方可保存 `latest` 作为本次读取的排他上界。
    ///
    /// 两次查询依次读取低水位和高水位，期间分区仍可写入或截断。
    ///
    /// # Errors
    ///
    /// 空白 topic 或负分区返回 [`KafkaError::Config`]。未连接返回 [`KafkaError::Connection`]，
    /// 关闭返回 [`KafkaError::Closed`]。查询超时返回 [`KafkaError::Timeout`]，
    /// broker 返回负水位或低水位超过高水位时返回 [`KafkaError::Backend`]。
    pub async fn partition_watermarks(
        &self,
        topic: &str,
        partition: i32,
    ) -> KafkaResult<PartitionWatermarks> {
        let client = self.partition_client(topic, partition).await?;
        let _operation = self.start_operation()?;
        let mut shutdown = self.shutdown_receiver();
        let offsets = async {
            let earliest = client.get_offset(OffsetAt::Earliest).await?;
            client
                .get_offset(OffsetAt::Latest)
                .await
                .map(|latest| (earliest, latest))
        };
        let (earliest, latest) = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => {
                return Err(KafkaError::Closed("partition_watermarks 因连接池关闭而取消".into()));
            }
            result = tokio::time::timeout(self.inner.config.operation_timeout, offsets) => {
                result.map_err(|_| KafkaError::Timeout("partition_watermarks 超时".into()))?
                    .map_err(|error| map_kafka_error("kafkax partition_watermarks", error))?
            }
        };
        PartitionWatermarks::from_offsets(earliest, latest)
    }

    /// 删除指定分区中 offset 严格小于 `offset` 的记录。
    ///
    /// 语义等价于前缀截断：抬升该分区 low watermark，被删记录不再可读，
    /// 但 offset 不会被复用。底层为 Kafka `DeleteRecords` API（`rskafka`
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
