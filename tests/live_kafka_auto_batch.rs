#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 以简化断言"
)]
//! live 自动攒批（kafkax）：`publish` 在 `batch_max_records > 0` 时的真实 broker 行为。
//!
//! 全部用例 `#[ignore]`，默认不跑（CI 行为不变）。显式运行：
//!
//! ```bash
//! eval "$(node /home/workspace/bytechainx/scripts/lib/config-file.mjs --shell-export /home/workspace/bytechainx/.config/kafkax.toml)"
//! cargo test --test live_kafka_auto_batch -- --ignored --test-threads=1
//! ```
//!
//! 凭据只从环境变量读取；topic 唯一化并在收尾删除。

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use kafkax::{ConsumerConfig, KafkaConfig, KafkaPool, PublishRecord};
use tokio::task::JoinSet;

fn unique_topic() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("系统时间应晚于 UNIX_EPOCH")
        .as_nanos();
    format!("kafkax_batch_{}_{}", std::process::id(), nanos)
}

/// 在 `from_env` 基础上叠加攒批配置（不改动环境变量本身）。
fn batched_config() -> KafkaConfig {
    let mut config = KafkaConfig::from_env().expect("FOUNDATIONX_KAFKAX_* 必须已注入");
    config.batch_max_records = 8;
    config.batch_max_wait = Duration::from_millis(20);
    config
}

/// 并发逐条 `publish`：攒批应把多条记录合并为少量 produce 请求，
/// 每条仍独立拿到真实 `Delivery`，且全部可被回读。
#[tokio::test]
#[ignore = "需要真实 Kafka 服务与 FOUNDATIONX_KAFKAX_* 环境变量"]
async fn live_auto_batch_concurrent_publish_roundtrip() {
    const RECORDS: usize = 24;

    let pool = KafkaPool::connect(batched_config())
        .await
        .expect("建连必须成功");
    let topic = unique_topic();
    pool.ensure_topic(&topic, 1, 1)
        .await
        .expect("幂等建主题必须成功");

    let producer = pool.producer();
    let mut set = JoinSet::new();
    for index in 0..RECORDS {
        let producer = producer.clone();
        let topic = topic.clone();
        set.spawn(async move {
            producer
                .publish(PublishRecord::payload(
                    &topic,
                    0,
                    Bytes::from(format!("auto-batch-{index:03}").into_bytes()),
                ))
                .await
        });
    }
    let mut offsets = Vec::with_capacity(RECORDS);
    while let Some(joined) = set.join_next().await {
        let delivery = joined
            .expect("publish 任务不得 panic")
            .expect("攒批 publish 必须成功");
        assert_eq!(delivery.partition, 0);
        assert!(delivery.offset >= 0, "broker 必须分配真实 offset");
        offsets.push(delivery.offset);
    }
    offsets.sort_unstable();
    // 同一分区上连续投递的 offset 必须互不相同（去重集合大小 = 记录数）。
    let unique: std::collections::BTreeSet<i64> = offsets.iter().copied().collect();
    assert_eq!(unique.len(), RECORDS, "每条记录必须拿到独立 offset");

    // 从最小 offset 起回读 RECORDS 条，逐条核对 payload 形态。
    let mut consumer = pool
        .consumer(ConsumerConfig::assign(&topic, 0).with_start_offset(offsets[0]))
        .await
        .expect("建立分区消费者必须成功");
    let mut seen = Vec::new();
    for _ in 0..RECORDS {
        let message = consumer
            .recv_timeout(Duration::from_secs(10))
            .await
            .expect("拉取不得超时")
            .expect("应取回攒批写入的消息");
        seen.push(String::from_utf8_lossy(message.payload_bytes()).into_owned());
    }
    seen.sort();
    for index in 0..RECORDS {
        assert!(
            seen.contains(&format!("auto-batch-{index:03}")),
            "缺少第 {index} 条 payload: {seen:?}"
        );
    }
    drop(consumer);

    pool.delete_topic(&topic).await.expect("删除主题必须成功");
    pool.close(Duration::from_secs(5))
        .await
        .expect("关闭必须成功");
}
