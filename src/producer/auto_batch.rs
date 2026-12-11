//! `auto_batch` 子模块。

// [INPUT]: 依赖连接池的攒批队列、记录转换和投递确认。
// [OUTPUT]: 入队记录并通过 oneshot 返回逐条回执。
// [POS]: 由达到触发条件的发布调用排空分组并投递。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;
use tokio::sync::oneshot;

use crate::batcher::{BatchState, PendingGroups, PendingRecord};
use crate::connection::KafkaPool;
use crate::error::{KafkaError, KafkaResult};
use crate::message::{Delivery, PublishRecord};

use super::delivery::{apply_batch_produce_outcome, limited_produce_await, record_if_closed};
use super::wire::build_wire_record;
use super::TRACING_TARGET;

/// 自动攒批路径：入队后等待回执；达到 `batch_max_records` 或超过
/// `batch_max_wait` 的调用方负责排空提交。
///
/// 与逐条 produce 的差异仅在「何时发 produce 请求」：每条记录仍独立
/// 等待自己的 `Delivery`，错误逐条回填。排队期间的等待计入
/// `delivery_timeout`（从入队时刻起算），超时返回的调用方无法撤回
/// 已入队记录——该记录可能稍后仍被投递，重试方必须按记录级幂等处理
/// （与 `publish_batch` 部分提交语义一致）。
pub(super) async fn publish_batched(
    pool: &KafkaPool,
    record: PublishRecord,
    batcher: Arc<BatchState>,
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
    let config = pool.config();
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
                flush_pending_groups(pool, groups).await;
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
/// 本函数由「触发排空」的 `publish` 调用方执行；其余等待者只等回执，
/// 因此单个慢调用方不会阻塞其它记录的提交。
async fn flush_pending_groups(pool: &KafkaPool, groups: PendingGroups) {
    let delivery_timeout = pool.config().delivery_timeout;
    for ((topic, partition), pending) in groups {
        let count = pending.len();
        let client = match pool.partition_client(&topic, partition).await {
            Ok(client) => client,
            Err(error) => {
                let error = record_if_closed(pool, error);
                for _ in 0..count {
                    pool.record_publish_err();
                }
                fail_pending(pending, &error);
                continue;
            }
        };
        let _operation = match pool.start_operation() {
            Ok(operation) => operation,
            Err(error) => {
                let error = record_if_closed(pool, error);
                for _ in 0..count {
                    pool.record_publish_err();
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
                    pool.record_publish_err();
                }
                fail_pending(pending, &error);
                continue;
            }
        };
        let shutdown = pool.shutdown_receiver();
        let outcome = limited_produce_await(shutdown, delivery_timeout, || async {
            client.produce(wires, KafkaPool::compression()).await
        })
        .await;
        let offsets = match apply_batch_produce_outcome(pool, &topic, partition, count, outcome) {
            Ok(offsets) => offsets,
            Err(error) => {
                fail_pending(pending, &error);
                continue;
            }
        };
        for (entry, offset) in pending.into_iter().zip(offsets) {
            // 等待方可能已超时放弃（rx dropped），发送失败属正常。
            let _ = entry.reply.send(Ok(Delivery { partition, offset }));
        }
        tracing::debug!(
            target: TRACING_TARGET,
            topic = %topic,
            partition,
            records = count,
            "kafkax 自动攒批 produce 成功"
        );
    }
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
