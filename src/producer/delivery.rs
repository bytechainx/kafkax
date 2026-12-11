//! `delivery` 子模块。

// [INPUT]: 依赖连接池关闭信号、投递超时和驱动错误映射。
// [OUTPUT]: 返回有界投递结果，校验 offset 数量并更新统计。
// [POS]: 单条发布、显式批量和自动攒批共用的确认层。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::future::Future;
use std::time::Duration;

use rskafka::client::error::Error as RskafkaError;
use tokio::sync::watch;

use crate::connection::KafkaPool;
use crate::error::{KafkaError, KafkaResult};
use crate::error_map::map_kafka_error;
use crate::lifecycle::wait_for_shutdown;
use crate::message::Delivery;

/// produce 在 shutdown / delivery 超时 / 完成 之间的有界等待结果。
#[derive(Debug)]
pub(super) enum LimitedProduceAwait<T, E> {
    /// 连接池关闭抢先。
    Cancelled,
    /// `delivery_timeout` 到期。
    TimedOut,
    /// produce future 完成。
    Ready(Result<T, E>),
}

/// 在 **shutdown 信号** 与 **投递超时** 之间竞争执行 `produce`。
pub(super) async fn limited_produce_await<F, Fut, T, E>(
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
pub(super) fn apply_limited_produce_outcome<E>(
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

/// 映射分区组的投递结果，并按组内记录数更新统计。
pub(super) fn apply_batch_produce_outcome(
    pool: &KafkaPool,
    topic: &str,
    partition: i32,
    count: usize,
    outcome: LimitedProduceAwait<Vec<i64>, RskafkaError>,
) -> KafkaResult<Vec<i64>> {
    match outcome {
        LimitedProduceAwait::Cancelled => {
            for _ in 0..count {
                pool.record_publish_cancelled();
            }
            Err(KafkaError::Closed("produce 因连接池关闭而取消".into()))
        }
        LimitedProduceAwait::TimedOut => {
            for _ in 0..count {
                pool.record_publish_timeout();
            }
            Err(KafkaError::Timeout("produce 等待 broker 确认超时".into()))
        }
        LimitedProduceAwait::Ready(Ok(offsets)) => {
            if offsets.len() != count {
                for _ in 0..count {
                    pool.record_publish_err();
                }
                return Err(KafkaError::Backend(format!(
                    "producer 已收到 broker 确认，但 offset 数量异常（期望 {count}，实际 {}，topic {topic} 分区 {partition}）",
                    offsets.len()
                )));
            }
            for _ in 0..count {
                pool.record_publish_ok();
            }
            Ok(offsets)
        }
        LimitedProduceAwait::Ready(Err(error)) => {
            for _ in 0..count {
                pool.record_publish_err();
            }
            Err(map_kafka_error("kafkax produce batch", error))
        }
    }
}

/// 连接池关闭导致的失败计入 `publish_cancelled`。
pub(super) fn record_if_closed(pool: &KafkaPool, error: KafkaError) -> KafkaError {
    if matches!(error, KafkaError::Closed(_)) {
        pool.record_publish_cancelled();
    }
    error
}
