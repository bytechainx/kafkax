//! `tests` 子模块。

// [INPUT]: 依赖生产者、离线连接池和可控投递 future。
// [OUTPUT]: 验证发布入口、投递统计和时间戳转换。
// [POS]: 生产者模块的离线单元测试。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use tokio::sync::watch;

use crate::config::{KafkaConfig, KafkaConfigBuilder};
use crate::connection::KafkaPool;
use crate::error::KafkaError;
use crate::message::{Delivery, PublishRecord, RecordTimestampNs};

use super::delivery::{apply_limited_produce_outcome, limited_produce_await, LimitedProduceAwait};
use super::wire::{build_wire_record, validate_publish_topic};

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
    let one: LimitedProduceAwait<Vec<i64>, KafkaError> = LimitedProduceAwait::Ready(Ok(vec![42]));
    let delivery =
        apply_limited_produce_outcome(&pool, 3, one, |error| error).expect("单条 offset 应成功");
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
    let error =
        apply_limited_produce_outcome(&pool, 0, outcome, KafkaError::Backend).expect_err("取消");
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
