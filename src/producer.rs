//! Kafka 生产者：等待 broker 确认，并受投递超时与关闭信号约束。

use std::collections::BTreeMap;
use std::future::Future;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use rskafka::record::Record;
use tokio::sync::{oneshot, watch};

use crate::batcher::{BatchState, PendingGroups, PendingRecord};
use crate::connection::KafkaPool;
use crate::error::{KafkaError, KafkaResult};
use crate::error_map::map_kafka_error;
use crate::lifecycle::wait_for_shutdown;
use crate::message::{Delivery, PublishRecord, RecordTimestampNs};

/// 可克隆的 producer 句柄（共享底层连接池）。
#[derive(Clone, Debug)]
pub struct KafkaProducer {
    pub(crate) pool: KafkaPool,
}

/// produce 在 shutdown / delivery 超时 / 完成 之间的有界等待结果。
#[derive(Debug)]
pub(crate) enum LimitedProduceAwait<T, E> {
    /// 连接池关闭抢先。
    Cancelled,
    /// `delivery_timeout` 到期。
    TimedOut,
    /// produce future 完成。
    Ready(Result<T, E>),
}

/// 在 **shutdown 信号** 与 **投递超时** 之间竞争执行 `produce`。
pub(crate) async fn limited_produce_await<F, Fut, T, E>(
    mut shutdown: watch::Receiver<bool>,
    delivery_timeout: Duration,
    produce: F,
) -> LimitedProduceAwait<T, E>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => LimitedProduceAwait::Cancelled,
        result = tokio::time::timeout(delivery_timeout, produce()) => match result {
            Ok(inner) => LimitedProduceAwait::Ready(inner),
            Err(_) => LimitedProduceAwait::TimedOut,
        },
    }
}

/// 把 [`limited_produce_await`] 的结果映射为 `Delivery` / 错误，并更新连接池统计。
pub(crate) fn apply_limited_produce_outcome<E>(
    pool: &KafkaPool,
    partition: i32,
    outcome: LimitedProduceAwait<Vec<i64>, E>,
    map_err: impl FnOnce(E) -> KafkaError,
) -> KafkaResult<Delivery> {
    match outcome {
        LimitedProduceAwait::Cancelled => {
            pool.record_publish_cancelled();
            Err(KafkaError::Closed("produce 因连接池关闭而取消".into()))
        }
        LimitedProduceAwait::TimedOut => {
            pool.record_publish_timeout();
            Err(KafkaError::Timeout("produce 等待 broker 确认超时".into()))
        }
        LimitedProduceAwait::Ready(Ok(offsets)) => {
            // `produce` 每次只提交一条记录（见 `KafkaProducer::publish`），因此 broker
            // 必须恰好回一个 offset。**绝不能**在缺失时回退成 `0`：`0` 是合法 offset，
            // 调用方无从分辨，会把「未知位点」当成真实位点写进下游。
            match offsets.as_slice() {
                [offset] => {
                    pool.record_publish_ok();
                    Ok(Delivery {
                        partition,
                        offset: *offset,
                    })
                }
                other => {
                    pool.record_publish_err();
                    Err(KafkaError::Backend(format!(
                        "producer 已收到 broker 确认，但 offset 数量异常（期望 1，实际 {}，分区 {partition}）",
                        other.len()
                    )))
                }
            }
        }
        LimitedProduceAwait::Ready(Err(error)) => {
            pool.record_publish_err();
            Err(map_err(error))
        }
    }
}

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
            return self.publish_batched(record, batcher).await;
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
            topic = %record.topic,
            partition = delivery.partition,
            offset = delivery.offset,
            "kafkax produce 成功"
        );
        Ok(delivery)
    }

    /// 自动攒批路径：入队后等待回执；达到 `batch_max_records` 或超过
    /// `batch_max_wait` 的调用方负责排空提交。
    ///
    /// 与逐条 produce 的差异仅在「何时发 produce 请求」：每条记录仍独立
    /// 等待自己的 `Delivery`，错误逐条回填。排队期间的等待计入
    /// `delivery_timeout`（从入队时刻起算），超时返回的调用方无法撤回
    /// 已入队记录——该记录可能稍后仍被投递，重试方必须按记录级幂等处理
    /// （与 `publish_batch` 部分提交语义一致）。
    async fn publish_batched(
        &self,
        record: PublishRecord,
        batcher: std::sync::Arc<BatchState>,
    ) -> KafkaResult<Delivery> {
        let (reply_tx, mut reply_rx) = oneshot::channel();
        let key = (record.topic.clone(), record.partition);
        batcher
            .push(
                key,
                PendingRecord {
                    record,
                    reply: reply_tx,
                },
            )
            .await;
        let config = self.pool.config();
        let max_records = config.batch_max_records;
        // 本调用方入队时刻起的两个截止：攒批等待窗与投递确认窗。
        let batch_deadline = Instant::now() + config.batch_max_wait;
        let delivery_deadline = Instant::now() + config.delivery_timeout;
        loop {
            let now = Instant::now();
            let due = now >= batch_deadline || batcher.total().await >= max_records;
            if due {
                let (groups, _) = batcher.take_all().await;
                if !groups.is_empty() {
                    self.flush_pending_groups(groups).await;
                }
            }
            let remaining = delivery_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(KafkaError::Timeout("produce 等待 broker 确认超时".into()));
            }
            // 睡到下一个唤醒点：攒批窗到期（去排空）或投递窗到期（超时返回）。
            // 攒批窗已过期时其触发职责本轮已尽（take_all 已执行），下一次需要
            // 动作的时刻只剩投递窗——否则 slice=0 会退化为忙等且永远不读回执。
            let wake = if Instant::now() >= batch_deadline {
                delivery_deadline
            } else {
                batch_deadline.min(delivery_deadline)
            };
            let slice = wake.saturating_duration_since(Instant::now());
            if slice.is_zero() {
                continue;
            }
            match tokio::time::timeout(slice, &mut reply_rx).await {
                // timeout 未到期 + 回执通道存活：`result` 即该记录的投递结果。
                Ok(Ok(result)) => return result,
                // 发送方被丢弃只可能发生在攒批状态随池销毁时；
                // 记录本身也已不可达，按关闭处理。
                Ok(Err(_)) => {
                    return Err(KafkaError::Closed("攒批回执通道已关闭".into()));
                }
                Err(_) => {}
            }
        }
    }

    /// 排空一批攒批记录：按 `(topic, partition)` 分组逐组 produce，
    /// 每条记录的 `Delivery` / 错误经各自 oneshot 回执返回。
    ///
    /// 本方法由「触发排空」的 `publish` 调用方执行；其余等待者只等回执，
    /// 因此单个慢调用方不会阻塞其它记录的提交。
    async fn flush_pending_groups(&self, groups: PendingGroups) {
        let delivery_timeout = self.pool.config().delivery_timeout;
        for ((topic, partition), pending) in groups {
            let count = pending.len();
            let client = match self.pool.partition_client(&topic, partition).await {
                Ok(client) => client,
                Err(error) => {
                    let error = record_if_closed(&self.pool, error);
                    for _ in 0..count {
                        self.pool.record_publish_err();
                    }
                    fail_pending(pending, &error);
                    continue;
                }
            };
            let _operation = match self.pool.start_operation() {
                Ok(operation) => operation,
                Err(error) => {
                    let error = record_if_closed(&self.pool, error);
                    for _ in 0..count {
                        self.pool.record_publish_err();
                    }
                    fail_pending(pending, &error);
                    continue;
                }
            };
            let fallback_timestamp = Utc::now();
            let wires = match pending
                .iter()
                .map(|entry| build_wire_record(&entry.record, fallback_timestamp))
                .collect::<KafkaResult<Vec<_>>>()
            {
                Ok(wires) => wires,
                Err(error) => {
                    for _ in 0..count {
                        self.pool.record_publish_err();
                    }
                    fail_pending(pending, &error);
                    continue;
                }
            };
            let shutdown = self.pool.shutdown_receiver();
            let outcome = limited_produce_await(shutdown, delivery_timeout, || async {
                client.produce(wires, KafkaPool::compression()).await
            })
            .await;
            match outcome {
                LimitedProduceAwait::Cancelled => {
                    for _ in 0..count {
                        self.pool.record_publish_cancelled();
                    }
                    fail_pending(
                        pending,
                        &KafkaError::Closed("produce 因连接池关闭而取消".into()),
                    );
                }
                LimitedProduceAwait::TimedOut => {
                    for _ in 0..count {
                        self.pool.record_publish_timeout();
                    }
                    fail_pending(
                        pending,
                        &KafkaError::Timeout("produce 等待 broker 确认超时".into()),
                    );
                }
                LimitedProduceAwait::Ready(Ok(offsets)) => {
                    if offsets.len() != count {
                        for _ in 0..count {
                            self.pool.record_publish_err();
                        }
                        fail_pending(
                            pending,
                            &KafkaError::Backend(format!(
                                "producer 已收到 broker 确认，但 offset 数量异常（期望 {count}，实际 {}，topic {topic} 分区 {partition}）",
                                offsets.len()
                            )),
                        );
                        continue;
                    }
                    for _ in 0..count {
                        self.pool.record_publish_ok();
                    }
                    for (entry, offset) in pending.into_iter().zip(offsets) {
                        // 等待方可能已超时放弃（rx dropped），发送失败属正常。
                        let _ = entry.reply.send(Ok(Delivery { partition, offset }));
                    }
                    tracing::debug!(
                        topic = %topic,
                        partition,
                        records = count,
                        "kafkax 自动攒批 produce 成功"
                    );
                }
                LimitedProduceAwait::Ready(Err(error)) => {
                    for _ in 0..count {
                        self.pool.record_publish_err();
                    }
                    let error = map_kafka_error("kafkax produce batch", error);
                    fail_pending(pending, &error);
                }
            }
        }
    }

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
            let offsets = match outcome {
                LimitedProduceAwait::Cancelled => {
                    for _ in 0..count {
                        self.pool.record_publish_cancelled();
                    }
                    return Err(KafkaError::Closed("produce 因连接池关闭而取消".into()));
                }
                LimitedProduceAwait::TimedOut => {
                    for _ in 0..count {
                        self.pool.record_publish_timeout();
                    }
                    return Err(KafkaError::Timeout("produce 等待 broker 确认超时".into()));
                }
                LimitedProduceAwait::Ready(Ok(offsets)) => {
                    if offsets.len() != count {
                        for _ in 0..count {
                            self.pool.record_publish_err();
                        }
                        return Err(KafkaError::Backend(format!(
                            "producer 已收到 broker 确认，但 offset 数量异常（期望 {count}，实际 {}，topic {topic} 分区 {partition}）",
                            offsets.len()
                        )));
                    }
                    for _ in 0..count {
                        self.pool.record_publish_ok();
                    }
                    offsets
                }
                LimitedProduceAwait::Ready(Err(error)) => {
                    for _ in 0..count {
                        self.pool.record_publish_err();
                    }
                    return Err(map_kafka_error("kafkax produce batch", error));
                }
            };
            for (slot, offset) in indices.iter().zip(offsets) {
                deliveries[*slot] = Delivery { partition, offset };
            }
            tracing::debug!(
                topic = %topic,
                partition,
                records = count,
                "kafkax produce batch 成功"
            );
        }
        Ok(deliveries)
    }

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

/// 将 [`PublishRecord`] 组装为底层 `rskafka::record::Record`。
///
/// 当记录携带显式 [`RecordTimestampNs`] 时，将其毫秒值写入 wire `timestamp`；
/// 否则使用 `fallback_timestamp`（保持旧接口向后兼容）。
pub(crate) fn build_wire_record(
    record: &PublishRecord,
    fallback_timestamp: DateTime<Utc>,
) -> KafkaResult<Record> {
    let timestamp = match record.timestamp {
        Some(ts) => ts.to_wire_datetime().ok_or_else(|| {
            KafkaError::Config(format!(
                "record timestamp 超出 chrono DateTime 表示范围: {} ns",
                ts.as_nanos()
            ))
        })?,
        None => fallback_timestamp,
    };
    Ok(Record {
        key: record.key.as_ref().map(|key| key.to_vec()),
        value: Some(record.payload.to_vec()),
        headers: record
            .headers
            .iter()
            .map(|(name, value)| (name.clone(), value.to_vec()))
            .collect::<BTreeMap<_, _>>(),
        timestamp,
    })
}

/// 给攒批中每条待提交记录回填同一个错误（等待方已放弃的发送失败被忽略）。
fn fail_pending(pending: Vec<PendingRecord>, error: &KafkaError) {
    for entry in pending {
        let _ = entry.reply.send(Err(clone_kafka_error(error)));
    }
}

/// `KafkaError` 不实现 `Clone`（`Io` 变体持有 `std::io::Error`）；
/// 攒批需要把同一组级错误分发给组内每条记录，这里按变体重建等价值。
fn clone_kafka_error(error: &KafkaError) -> KafkaError {
    match error {
        KafkaError::Config(message) => KafkaError::Config(message.clone()),
        KafkaError::Connection(message) => KafkaError::Connection(message.clone()),
        KafkaError::Backend(message) => KafkaError::Backend(message.clone()),
        KafkaError::Transient(message) => KafkaError::Transient(message.clone()),
        KafkaError::Serialization(message) => KafkaError::Serialization(message.clone()),
        KafkaError::Io(inner) => {
            KafkaError::Io(std::io::Error::new(inner.kind(), inner.to_string()))
        }
        KafkaError::Timeout(message) => KafkaError::Timeout(message.clone()),
        KafkaError::Unsupported(message) => KafkaError::Unsupported(message.clone()),
        KafkaError::Closed(message) => KafkaError::Closed(message.clone()),
    }
}

/// 连接池关闭导致的失败计入 `publish_cancelled`。
fn record_if_closed(pool: &KafkaPool, error: KafkaError) -> KafkaError {
    if matches!(error, KafkaError::Closed(_)) {
        pool.record_publish_cancelled();
    }
    error
}

/// 在 broker I/O 前校验 topic 形状。
fn validate_publish_topic(topic: &str) -> KafkaResult<()> {
    if topic.trim().is_empty() {
        return Err(KafkaError::Config("topic 不能为空".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{KafkaConfig, KafkaConfigBuilder};

    #[tokio::test]
    async fn publish_after_close_reports_closed_and_counts_cancel() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        pool.close(Duration::from_millis(200)).await.expect("关闭");
        let producer = pool.producer();
        let error = producer
            .publish(PublishRecord::payload("t", 0, Bytes::from_static(b"x")))
            .await
            .expect_err("已关闭");
        assert!(matches!(error, KafkaError::Closed(_)));
        assert!(pool.stats().publish_cancelled >= 1);
    }

    #[tokio::test]
    async fn publish_batch_empty_is_noop() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        let deliveries = pool
            .producer()
            .publish_batch(Vec::new())
            .await
            .expect("空批次是合法 no-op");
        assert_eq!(deliveries, Vec::new());
    }

    #[tokio::test]
    async fn publish_batch_validates_shape_before_broker_io() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        let producer = pool.producer();
        // 任一记录非法即整体拒绝，且发生在任何 broker I/O 之前。
        let records = vec![
            PublishRecord::payload("ok", 0, Bytes::from_static(b"a")),
            PublishRecord::payload("  ", 0, Bytes::from_static(b"b")),
        ];
        assert!(matches!(
            producer.publish_batch(records).await,
            Err(KafkaError::Config(_))
        ));
        let records = vec![
            PublishRecord::payload("ok", 0, Bytes::from_static(b"a")),
            PublishRecord::payload("ok", -1, Bytes::from_static(b"b")),
        ];
        assert!(matches!(
            producer.publish_batch(records).await,
            Err(KafkaError::Config(_))
        ));
    }

    #[tokio::test]
    async fn publish_batch_after_close_reports_closed() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        pool.close(Duration::from_millis(200)).await.expect("关闭");
        let error = pool
            .producer()
            .publish_batch(vec![PublishRecord::payload(
                "t",
                0,
                Bytes::from_static(b"x"),
            )])
            .await
            .expect_err("已关闭");
        assert!(matches!(error, KafkaError::Closed(_)));
    }

    #[tokio::test]
    async fn shape_is_validated_before_broker_io() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        let producer = pool.producer();
        assert!(matches!(
            producer
                .publish(PublishRecord::payload("  ", 0, Bytes::new()))
                .await,
            Err(KafkaError::Config(_))
        ));
        assert!(matches!(
            producer
                .publish(PublishRecord::payload("t", -1, Bytes::new()))
                .await,
            Err(KafkaError::Config(_))
        ));
    }

    /// broker 确认但未回 offset 时**必须报错**，不得伪造 `0`。
    ///
    /// 回归保护：此前实现是 `offsets.first().copied().unwrap_or(0)`，而 `0` 本身
    /// 是合法 offset——调用方无法察觉，会把一个编造的位点当成 broker 分配的真实
    /// 位点。同一 `match` 的其它三个分支（取消 / 超时 / 远端错误）全部返回 `Err`，
    /// 只有这条曾经静默成功。
    #[test]
    fn produce_without_offset_is_an_error_not_a_fabricated_zero() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");

        let empty: LimitedProduceAwait<Vec<i64>, KafkaError> =
            LimitedProduceAwait::Ready(Ok(Vec::new()));
        let error = apply_limited_produce_outcome(&pool, 3, empty, |error| error)
            .expect_err("空 offset 列表必须报错，而不是给出 offset=0");
        assert!(matches!(error, KafkaError::Backend(_)), "{error:?}");
        assert!(
            !error.is_retryable(),
            "协议异常不可重试：重试可能导致重复写入"
        );

        // 数量多于 1 同样异常（每次只提交一条记录）。
        let too_many: LimitedProduceAwait<Vec<i64>, KafkaError> =
            LimitedProduceAwait::Ready(Ok(vec![7, 8]));
        assert!(matches!(
            apply_limited_produce_outcome(&pool, 3, too_many, |error| error),
            Err(KafkaError::Backend(_))
        ));

        // 恰好一个：正常路径，offset 原样透传。
        let one: LimitedProduceAwait<Vec<i64>, KafkaError> =
            LimitedProduceAwait::Ready(Ok(vec![42]));
        let delivery = apply_limited_produce_outcome(&pool, 3, one, |error| error)
            .expect("单条 offset 应成功");
        assert_eq!(delivery.partition, 3);
        assert_eq!(delivery.offset, 42);
    }

    #[test]
    fn empty_topic_rejected() {
        assert!(validate_publish_topic("  ").is_err());
        validate_publish_topic("orders").expect("合法 topic");
    }

    #[tokio::test]
    async fn limited_await_timeout_arm_increments_publish_timeouts() {
        let pool = KafkaPool::new(
            KafkaConfigBuilder::new()
                .delivery_timeout(Duration::from_millis(25))
                .build()
                .expect("配置合法"),
        )
        .expect("配置合法");
        let (_tx, rx) = watch::channel(false);
        let outcome = limited_produce_await(rx, Duration::from_millis(25), || async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<Vec<i64>, String>(vec![1])
        })
        .await;
        assert!(matches!(outcome, LimitedProduceAwait::TimedOut));

        let error = apply_limited_produce_outcome(&pool, 0, outcome, KafkaError::Backend)
            .expect_err("超时应失败");
        assert!(matches!(error, KafkaError::Timeout(_)));
        let stats = pool.stats();
        assert_eq!(stats.publish_timeouts, 1);
        assert_eq!(stats.publish_cancelled, 0);
        assert_eq!(stats.publish_failed, 1);
    }

    #[tokio::test]
    async fn limited_await_cancel_arm_increments_publish_cancelled() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move {
            limited_produce_await(rx, Duration::from_secs(60), || async {
                std::future::pending::<Result<Vec<i64>, String>>().await
            })
            .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        tx.send(true).expect("广播关闭");

        let outcome = handle.await.expect("等待任务");
        assert!(matches!(outcome, LimitedProduceAwait::Cancelled));
        let error = apply_limited_produce_outcome(&pool, 0, outcome, KafkaError::Backend)
            .expect_err("取消");
        assert!(matches!(error, KafkaError::Closed(_)));
        let stats = pool.stats();
        assert_eq!(stats.publish_cancelled, 1);
        assert_eq!(stats.publish_timeouts, 0);
        assert_eq!(stats.publish_failed, 1);
    }

    #[tokio::test]
    async fn limited_await_ready_arms_update_stats() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        let (_tx, rx) = watch::channel(false);
        let outcome = limited_produce_await(rx, Duration::from_secs(1), || async {
            Ok::<Vec<i64>, String>(vec![9])
        })
        .await;
        let delivery =
            apply_limited_produce_outcome(&pool, 2, outcome, KafkaError::Backend).expect("成功");
        assert_eq!(
            delivery,
            Delivery {
                partition: 2,
                offset: 9
            }
        );
        assert_eq!(pool.stats().published, 1);

        let (_tx, rx) = watch::channel(false);
        let outcome = limited_produce_await(rx, Duration::from_secs(1), || async {
            Err::<Vec<i64>, String>("broker boom".into())
        })
        .await;
        assert!(matches!(
            apply_limited_produce_outcome(&pool, 0, outcome, KafkaError::Transient),
            Err(KafkaError::Transient(_))
        ));
        assert_eq!(pool.stats().publish_failed, 1);
    }

    #[test]
    fn build_wire_record_maps_explicit_timestamp_and_preserves_headers() {
        let fallback = DateTime::<Utc>::from_timestamp_millis(999_999).expect("fallback");

        // 1. 未设置时间戳时向后兼容，回退至 fallback 且不添加 header。
        let legacy = PublishRecord::payload("orders", 0, Bytes::from_static(b"v"))
            .header("k", Bytes::from_static(b"1"));
        let wire_legacy = build_wire_record(&legacy, fallback).expect("组装成功");
        assert_eq!(wire_legacy.timestamp, fallback);
        assert_eq!(wire_legacy.headers.get("k"), Some(&b"1".to_vec()));
        assert!(!wire_legacy
            .headers
            .contains_key(crate::message::HEADER_RECORD_TIMESTAMP_NS));

        // 2. 整毫秒正时间戳（不带 ns header）。
        let exact_pos = RecordTimestampNs::new(1_700_000_000_123_000_000);
        let rec_exact =
            PublishRecord::payload("orders", 0, Bytes::from_static(b"v")).with_timestamp(exact_pos);
        let wire_exact = build_wire_record(&rec_exact, fallback).expect("组装成功");
        assert_eq!(wire_exact.timestamp.timestamp_millis(), 1_700_000_000_123);
        assert!(!wire_exact
            .headers
            .contains_key(crate::message::HEADER_RECORD_TIMESTAMP_NS));

        // 3. 负 epoch 亚毫秒 + 附带 x-record-timestamp-ns header，并保留已有业务 header。
        let neg_sub_ms = RecordTimestampNs::new(-1_500_000);
        let rec_neg = PublishRecord::payload("orders", 0, Bytes::from_static(b"v"))
            .header("trace-id", Bytes::from_static(b"t-42"))
            .with_timestamp_and_ns_header(neg_sub_ms);
        let wire_neg = build_wire_record(&rec_neg, fallback).expect("组装成功");
        assert_eq!(wire_neg.timestamp.timestamp_millis(), -2);
        assert_eq!(wire_neg.headers.get("trace-id"), Some(&b"t-42".to_vec()));
        assert_eq!(
            wire_neg
                .headers
                .get(crate::message::HEADER_RECORD_TIMESTAMP_NS),
            Some(&b"-1500000".to_vec())
        );

        // 4. 负 epoch 整毫秒。
        let neg_exact = RecordTimestampNs::new(-1_000_000);
        let rec_neg_exact = PublishRecord::payload("orders", 0, Bytes::from_static(b"v"))
            .with_timestamp_ns(neg_exact, true);
        let wire_neg_exact = build_wire_record(&rec_neg_exact, fallback).expect("组装成功");
        assert_eq!(wire_neg_exact.timestamp.timestamp_millis(), -1);
        assert_eq!(
            wire_neg_exact
                .headers
                .get(crate::message::HEADER_RECORD_TIMESTAMP_NS),
            Some(&b"-1000000".to_vec())
        );
    }

    #[tokio::test]
    async fn publish_with_timestamp_validates_shape_and_closed_state() {
        let pool = KafkaPool::new(KafkaConfig::default()).expect("配置合法");
        let producer = pool.producer();
        let ts = RecordTimestampNs::new(1_700_000_000_000_000_000);
        assert!(matches!(
            producer
                .publish_with_timestamp(
                    PublishRecord::payload(" ", 0, Bytes::from_static(b"x")),
                    ts,
                    true,
                )
                .await,
            Err(KafkaError::Config(_))
        ));

        pool.close(Duration::from_millis(200)).await.expect("关闭");
        assert!(matches!(
            producer
                .publish_with_timestamp(
                    PublishRecord::payload("orders", 0, Bytes::from_static(b"x")),
                    ts,
                    true,
                )
                .await,
            Err(KafkaError::Closed(_))
        ));
    }
}
