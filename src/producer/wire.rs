//! `wire` 子模块。

// [INPUT]: 依赖 PublishRecord、chrono 和 rskafka。
// [OUTPUT]: 校验主题并构建 Kafka 线协议记录。
// [POS]: 把各发布入口的记录转换为底层驱动输入。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rskafka::record::Record;

use crate::error::{KafkaError, KafkaResult};
use crate::message::PublishRecord;

/// 将 [`PublishRecord`] 组装为底层 `rskafka::record::Record`。
///
/// 当记录携带显式 [`RecordTimestampNs`](crate::RecordTimestampNs) 时，将其毫秒值写入 wire `timestamp`；
/// 否则使用 `fallback_timestamp`（保持旧接口向后兼容）。
pub(super) fn build_wire_record(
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

/// 在 broker I/O 前校验 topic 形状。
pub(super) fn validate_publish_topic(topic: &str) -> KafkaResult<()> {
    if topic.trim().is_empty() {
        return Err(KafkaError::Config("topic 不能为空".into()));
    }
    Ok(())
}
