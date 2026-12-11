//! `batch` 子模块。

// [INPUT]: 依赖连接池、投递确认和记录转换。
// [OUTPUT]: 实现显式批量发布。
// [POS]: 按主题和分区串行投递分组，按输入顺序回填回执。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::collections::BTreeMap;

use chrono::Utc;

use crate::connection::KafkaPool;
use crate::error::{KafkaError, KafkaResult};
use crate::message::{Delivery, PublishRecord};

use super::delivery::{apply_batch_produce_outcome, limited_produce_await, record_if_closed};
use super::wire::{build_wire_record, validate_publish_topic};
use super::{KafkaProducer, TRACING_TARGET};

impl KafkaProducer {
    /// 批量发布：按 `(topic, partition)` 分组，每组一次 produce 请求
    /// （组内多记录同请求），组间串行提交。返回与输入等长、同序的
    /// [`Delivery`]。
    ///
    /// 相比逐条 [`publish`](Self::publish)，一次 broker 往返可携带整组
    /// 记录，是吞吐敏感场景的推荐路径；语义仍是 at-least-once
    /// （无幂等 / 事务生产者）。
    ///
    /// # Errors
    ///
    /// 任一记录 topic 为空或 partition 为负、连接池已关闭、投递超时或
    /// broker 返回错误。**部分提交**：某分区组失败时，先前已提交的组
    /// 不会回滚——调用方重试必须按记录级幂等（如 `event_id` 去重）处理，
    /// 不能假设「整批要么全成要么全不成」。broker 必须为每条记录各回
    /// 一个 offset，数量不符视为协议异常。
    pub async fn publish_batch(&self, records: Vec<PublishRecord>) -> KafkaResult<Vec<Delivery>> {
        self.pool
            .ensure_open()
            .map_err(|error| record_if_closed(&self.pool, error))?;
        if records.is_empty() {
            return Ok(Vec::new());
        }
        for record in &records {
            validate_publish_topic(&record.topic)?;
            if record.partition < 0 {
                return Err(KafkaError::Config("partition 不能为负".into()));
            }
        }
        // 按 (topic, partition) 分组，记录原始下标以便按输入序回填 Delivery。
        let mut groups: BTreeMap<(String, i32), Vec<usize>> = BTreeMap::new();
        for (index, record) in records.iter().enumerate() {
            groups
                .entry((record.topic.clone(), record.partition))
                .or_default()
                .push(index);
        }
        let timestamp = Utc::now();
        let delivery_timeout = self.pool.config().delivery_timeout;
        let mut deliveries = vec![
            Delivery {
                partition: 0,
                offset: 0
            };
            records.len()
        ];
        for ((topic, partition), indices) in groups {
            let client = match self.pool.partition_client(&topic, partition).await {
                Ok(client) => client,
                Err(error) => return Err(record_if_closed(&self.pool, error)),
            };
            let _operation = self
                .pool
                .start_operation()
                .map_err(|error| record_if_closed(&self.pool, error))?;
            let wires = indices
                .iter()
                .map(|&index| build_wire_record(&records[index], timestamp))
                .collect::<KafkaResult<Vec<_>>>()?;
            let count = wires.len();
            let shutdown = self.pool.shutdown_receiver();
            let outcome = limited_produce_await(shutdown, delivery_timeout, || async {
                client.produce(wires, KafkaPool::compression()).await
            })
            .await;
            let offsets =
                apply_batch_produce_outcome(&self.pool, &topic, partition, count, outcome)?;
            for (slot, offset) in indices.iter().zip(offsets) {
                deliveries[*slot] = Delivery { partition, offset };
            }
            tracing::debug!(
                target: TRACING_TARGET,
                topic = %topic,
                partition,
                records = count,
                "kafkax produce batch 成功"
            );
        }
        Ok(deliveries)
    }
}
