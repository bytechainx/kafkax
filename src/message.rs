//! Kafka 消息、生产记录与稳定 broker location 编码。

use std::collections::BTreeMap;

use bytes::Bytes;
use chrono::{DateTime, Utc};

/// 携带完整纳秒时间戳字符串的 Kafka record header 名称。
pub const HEADER_RECORD_TIMESTAMP_NS: &str = "x-record-timestamp-ns";

/// 1 毫秒对应的纳秒数。
const NANOS_PER_MILLI: i64 = 1_000_000;

/// Kafka 生产记录的自有纳秒时间载体（相对 Unix epoch 的有符号纳秒数）。
///
/// Kafka 协议层 record `timestamp` 为毫秒整数；本类型用于在适配器内部以纳秒粒度
/// 表达时间并显式转换为精确毫秒或向下取整毫秒（含负 epoch 欧几里得下取整）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RecordTimestampNs(i64);

impl RecordTimestampNs {
    /// 以相对 Unix epoch 的纳秒数构造时间载体（支持负 epoch）。
    #[must_use]
    pub const fn new(nanos: i64) -> Self {
        Self(nanos)
    }

    /// 返回原始 Unix 纳秒值。
    #[must_use]
    pub const fn as_nanos(self) -> i64 {
        self.0
    }

    /// 若纳秒值恰好对齐整毫秒（无亚毫秒余数），返回精确毫秒；否则返回 `None`。
    #[must_use]
    pub const fn to_millis_exact(self) -> Option<i64> {
        if self.0 % NANOS_PER_MILLI == 0 {
            Some(self.0 / NANOS_PER_MILLI)
        } else {
            None
        }
    }

    /// 向下取整为 Unix 毫秒（使用欧几里得除法，保证负 epoch 同样向负无穷取整）。
    #[must_use]
    pub const fn to_millis_floor(self) -> i64 {
        self.0.div_euclid(NANOS_PER_MILLI)
    }

    /// 转换为写入 Kafka wire `Record::timestamp` 的毫秒对齐 `DateTime<Utc>`。
    #[must_use]
    pub(crate) fn to_wire_datetime(self) -> Option<DateTime<Utc>> {
        DateTime::<Utc>::from_timestamp_millis(self.to_millis_floor())
    }
}

/// 编码 broker location：`topic/partition/offset`。
///
/// # Examples
///
/// ```
/// use kafkax::encode_bus_id;
///
/// let id = encode_bus_id("orders", 3, 42);
/// assert_eq!(id, "orders/3/42");
/// ```
#[must_use]
pub fn encode_bus_id(topic: &str, partition: i32, offset: i64) -> String {
    format!("{topic}/{partition}/{offset}")
}

/// 解析 `topic/partition/offset`；格式非法返回 `None`。
///
/// topic 中允许出现 `/`（从右向左解析）。
#[must_use]
pub fn parse_bus_id(id: &str) -> Option<(&str, i32, i64)> {
    let mut parts = id.rsplitn(3, '/');
    let offset = parts.next()?.parse().ok()?;
    let partition = parts.next()?.parse().ok()?;
    let topic = parts.next()?;
    if topic.is_empty() {
        return None;
    }
    Some((topic, partition, offset))
}

/// 应用层稳定分区路由：相同 key 在固定 `partitions` 下映射到同一分区。
///
/// 使用 64 位 FNV-1a（`offset = 0xcbf29ce484222325`，`prime = 0x100000001b3`）
/// 对原始 `key` 字节哈希并取模：`fnv1a_64(key) % partitions`。
/// 相比 `DefaultHasher`（Rust 官方不保证跨版本稳定），本实现保证跨进程、跨平台、
/// 跨 Rust 工具链版本完全确定；这是本库的显式路由辅助，不是 broker 侧的
/// sticky partitioner / murmur2 协议保证。`partitions <= 1`（含 `0` 与负数）时返回 `0`。
#[must_use]
pub fn partition_for_key(key: &[u8], partitions: i32) -> i32 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    if partitions <= 1 {
        return 0;
    }
    let Ok(divisor) = u64::try_from(partitions) else {
        return 0;
    };
    let mut hash = FNV_OFFSET_BASIS;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    i32::try_from(hash % divisor).unwrap_or(0)
}

/// 生产侧交付回执。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivery {
    /// 目标分区。
    pub partition: i32,
    /// broker 分配的 offset。
    pub offset: i64,
}

/// 生产侧记录（topic / 分区 / 载荷 / key / headers / 可选时间戳）。
///
/// 经 [`KafkaProducer::publish`](crate::KafkaProducer::publish) 发往 broker。
#[derive(Debug, Clone)]
pub struct PublishRecord {
    /// topic。
    pub topic: String,
    /// 目标分区（由调用方决定；可用 [`partition_for_key`]）。
    pub partition: i32,
    /// 载荷。
    pub payload: Bytes,
    /// 可选 key。
    pub key: Option<Bytes>,
    /// 可选 headers（顺序无关；wire 上为 map）。
    pub headers: BTreeMap<String, Bytes>,
    /// 可选显式记录时间戳；为 `None` 时由 producer 在发送时回退至 `Utc::now()`。
    pub timestamp: Option<RecordTimestampNs>,
}

impl PublishRecord {
    /// 构造仅含 payload 的记录。
    #[must_use]
    pub fn payload(topic: impl Into<String>, partition: i32, payload: Bytes) -> Self {
        Self {
            topic: topic.into(),
            partition,
            payload,
            key: None,
            headers: BTreeMap::new(),
            timestamp: None,
        }
    }

    /// 设置 key。
    #[must_use]
    pub fn with_key(mut self, key: Bytes) -> Self {
        self.key = Some(key);
        self
    }

    /// 插入单个 header（同名覆盖）。
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: Bytes) -> Self {
        self.headers.insert(name.into(), value);
        self
    }

    /// 显式设置记录时间戳（将毫秒写入 Kafka record `timestamp`，不额外写 header）。
    #[must_use]
    pub fn with_timestamp(mut self, timestamp: RecordTimestampNs) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// 显式设置记录时间戳，并按需在 headers 中附带 [`HEADER_RECORD_TIMESTAMP_NS`]
    /// 完整纳秒字符串。
    #[must_use]
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "既有公开 API 签名保持向后兼容"
    )]
    pub fn with_timestamp_ns(
        mut self,
        timestamp: RecordTimestampNs,
        include_ns_header: bool,
    ) -> Self {
        self.timestamp = Some(timestamp);
        if include_ns_header {
            self.headers.insert(
                HEADER_RECORD_TIMESTAMP_NS.to_string(),
                Bytes::from(timestamp.as_nanos().to_string()),
            );
        }
        self
    }

    /// 显式设置记录时间戳，并在 headers 中附带 [`HEADER_RECORD_TIMESTAMP_NS`] 完整纳秒字符串。
    #[must_use]
    pub fn with_timestamp_and_ns_header(self, timestamp: RecordTimestampNs) -> Self {
        self.with_timestamp_ns(timestamp, true)
    }
}

/// 消费到的消息（带 partition/offset/key/headers/timestamp）。
#[derive(Debug, Clone)]
pub struct KafkaMessage {
    /// topic。
    pub topic: String,
    /// 分区。
    pub partition: i32,
    /// offset。
    pub offset: i64,
    /// 载荷；`None` 表示 **tombstone**（Kafka 的 null value，compacted topic 的删除标记）。
    ///
    /// 注意与「空载荷」区分：后者是 [`Some`] 包裹的零长 [`Bytes`]，两者语义不同。
    /// 只关心字节内容、不需要区分二者时用 [`KafkaMessage::payload_bytes`]。
    pub payload: Option<Bytes>,
    /// 可选 key（Kafka 的 key 与 value 同为零可空字段，故二者都是 `Option`）。
    pub key: Option<Bytes>,
    /// 记录 headers。
    pub headers: BTreeMap<String, Bytes>,
    /// 记录时间戳（broker/record 侧）。
    pub timestamp: Option<DateTime<Utc>>,
}

impl KafkaMessage {
    /// 编码为稳定 broker location 字符串。
    #[must_use]
    pub fn bus_id(&self) -> String {
        encode_bus_id(&self.topic, self.partition, self.offset)
    }

    /// 读取 header；不存在返回 `None`。
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&Bytes> {
        self.headers.get(name)
    }

    /// 从 [`HEADER_RECORD_TIMESTAMP_NS`] header 解析完整纳秒时间戳；缺失或非法返回 `None`。
    #[must_use]
    pub fn header_timestamp_ns(&self) -> Option<RecordTimestampNs> {
        let raw = self.headers.get(HEADER_RECORD_TIMESTAMP_NS)?;
        let text = std::str::from_utf8(raw).ok()?;
        text.parse::<i64>().ok().map(RecordTimestampNs::new)
    }

    /// 载荷字节；tombstone（[`payload`](Self::payload) 为 `None`）时返回**空切片**。
    ///
    /// 这是「不区分 tombstone 与空载荷」的便捷路径。需要区分二者的调用方请直接匹配
    /// [`payload`](Self::payload)——只靠 `is_empty()` 无法分辨，因为零长载荷本身
    /// 就是完全合法的 value。
    #[must_use]
    pub fn payload_bytes(&self) -> &[u8] {
        match &self.payload {
            Some(payload) => payload.as_ref(),
            None => &[],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_bus_id() {
        let id = encode_bus_id("orders", 3, 42);
        assert_eq!(id, "orders/3/42");
        let (topic, partition, offset) = parse_bus_id(&id).expect("解析成功");
        assert_eq!((topic, partition, offset), ("orders", 3, 42));
    }

    #[test]
    fn topic_with_slash_roundtrips() {
        let id = encode_bus_id("a/b", 0, 1);
        let (topic, partition, offset) = parse_bus_id(&id).expect("解析成功");
        assert_eq!((topic, partition, offset), ("a/b", 0, 1));
    }

    #[test]
    fn parse_bus_id_rejects_malformed() {
        for id in ["", "onlytopic", "/0/1", "t/x/1", "t/0/x"] {
            assert!(parse_bus_id(id).is_none(), "应拒绝: {id}");
        }
    }

    #[test]
    fn partition_for_key_is_deterministic_and_bounded() {
        assert_eq!(partition_for_key(b"same", 3), partition_for_key(b"same", 3));
        for key in [b"a".as_slice(), b"orders-1", b"long-key-value"] {
            let partition = partition_for_key(key, 5);
            assert!((0..5).contains(&partition), "越界: {partition}");
        }
    }

    #[test]
    fn partition_for_key_matches_fnv1a_golden_vectors() {
        // 标准 FNV-1a 64-bit 向量（offset=0xcbf29ce484222325, prime=0x100000001b3）：
        // - ""       -> 0xcbf2_9ce4_8422_2325
        // - "a"      -> 0xaf63_dc4c_8601_ec8c
        // - "foobar" -> 0x8594_4171_f739_67e8
        let cases: &[(&[u8], u64)] = &[
            (b"", 0xcbf2_9ce4_8422_2325),
            (b"a", 0xaf63_dc4c_8601_ec8c),
            (b"foobar", 0x8594_4171_f739_67e8),
        ];
        for &(key, expected_hash) in cases {
            for partitions in [2_i32, 4, 7, 16, 31] {
                let divisor = u64::try_from(partitions).expect("正分区数");
                let expected = i32::try_from(expected_hash % divisor).expect("余数在 i32 范围内");
                assert_eq!(
                    partition_for_key(key, partitions),
                    expected,
                    "key={key:?} partitions={partitions}"
                );
                assert_eq!(
                    partition_for_key(key, partitions),
                    expected,
                    "重复调用必须稳定"
                );
            }
        }
    }

    #[test]
    fn partition_for_key_handles_zero_and_non_positive_partitions() {
        for key in [b"".as_slice(), b"a", b"foobar", b"orders-1"] {
            assert_eq!(partition_for_key(key, 0), 0);
            assert_eq!(partition_for_key(key, 1), 0);
            assert_eq!(partition_for_key(key, -1), 0);
            assert_eq!(partition_for_key(key, i32::MIN), 0);
        }
    }

    #[test]
    fn publish_record_builder_sets_key_and_header() {
        let record = PublishRecord::payload("t", 1, Bytes::from_static(b"p"))
            .with_key(Bytes::from_static(b"k"))
            .header("trace-id", Bytes::from_static(b"1"));
        assert_eq!(record.partition, 1);
        assert_eq!(record.key.as_ref().map(AsRef::as_ref), Some(&b"k"[..]));
        assert_eq!(
            record.headers.get("trace-id").map(AsRef::as_ref),
            Some(&b"1"[..])
        );
    }

    /// tombstone 必须能与「空载荷」区分——这正是把 `payload` 改为 `Option<Bytes>` 的原因。
    ///
    /// 回归保护：此前 `payload: Bytes` 配合消费侧的 `record.value.unwrap_or_default()`，
    /// Kafka 的 null value（tombstone）会被读成空串；而零长 value 同样是空串，调用方
    /// 只能靠 `is_empty()` 猜，**猜不出来**。
    #[test]
    fn payload_distinguishes_tombstone_from_empty_value() {
        let message = |payload: Option<Bytes>| KafkaMessage {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            payload,
            key: None,
            headers: BTreeMap::new(),
            timestamp: None,
        };

        let tombstone = message(None);
        let empty_value = message(Some(Bytes::new()));

        // 便捷访问器对二者都给出空切片……
        assert_eq!(tombstone.payload_bytes(), b"");
        assert_eq!(empty_value.payload_bytes(), b"");
        // ……但 `payload` 本身可被区分（旧类型做不到这一点）。
        assert!(tombstone.payload.is_none());
        assert!(empty_value.payload.is_some());
        assert_ne!(tombstone.payload, empty_value.payload);

        assert_eq!(
            message(Some(Bytes::from_static(b"x"))).payload_bytes(),
            b"x"
        );
    }

    #[test]
    fn message_bus_id_and_header_lookup() {
        let message = KafkaMessage {
            topic: "t".into(),
            partition: 2,
            offset: 9,
            payload: Some(Bytes::from_static(b"p")),
            key: Some(Bytes::from_static(b"k")),
            headers: BTreeMap::from([("h".into(), Bytes::from_static(b"v"))]),
            timestamp: None,
        };
        assert_eq!(message.bus_id(), encode_bus_id("t", 2, 9));
        assert_eq!(message.header("h").map(AsRef::as_ref), Some(&b"v"[..]));
        assert!(message.header("missing").is_none());
    }

    #[test]
    fn record_timestamp_ns_exact_and_floor_millis_handle_negative_epochs() {
        assert_eq!(RecordTimestampNs::new(0).as_nanos(), 0);
        assert_eq!(RecordTimestampNs::new(0).to_millis_exact(), Some(0));
        assert_eq!(RecordTimestampNs::new(0).to_millis_floor(), 0);

        // 正时间戳：整毫秒与亚毫秒
        assert_eq!(RecordTimestampNs::new(1_000_000).to_millis_exact(), Some(1));
        assert_eq!(RecordTimestampNs::new(1_000_000).to_millis_floor(), 1);
        assert_eq!(RecordTimestampNs::new(999_999).to_millis_exact(), None);
        assert_eq!(RecordTimestampNs::new(999_999).to_millis_floor(), 0);
        assert_eq!(RecordTimestampNs::new(1_500_000).to_millis_exact(), None);
        assert_eq!(RecordTimestampNs::new(1_500_000).to_millis_floor(), 1);

        // 负 epoch：向负无穷取整而非向零截断
        assert_eq!(RecordTimestampNs::new(-1).to_millis_exact(), None);
        assert_eq!(RecordTimestampNs::new(-1).to_millis_floor(), -1);
        assert_eq!(RecordTimestampNs::new(-999_999).to_millis_exact(), None);
        assert_eq!(RecordTimestampNs::new(-999_999).to_millis_floor(), -1);
        assert_eq!(
            RecordTimestampNs::new(-1_000_000).to_millis_exact(),
            Some(-1)
        );
        assert_eq!(RecordTimestampNs::new(-1_000_000).to_millis_floor(), -1);
        assert_eq!(RecordTimestampNs::new(-1_000_001).to_millis_exact(), None);
        assert_eq!(RecordTimestampNs::new(-1_000_001).to_millis_floor(), -2);
        assert_eq!(RecordTimestampNs::new(-1_500_000).to_millis_exact(), None);
        assert_eq!(RecordTimestampNs::new(-1_500_000).to_millis_floor(), -2);

        // 极值不溢出
        assert_eq!(RecordTimestampNs::new(i64::MIN).to_millis_exact(), None);
        assert_eq!(
            RecordTimestampNs::new(i64::MIN).to_millis_floor(),
            -9_223_372_036_855
        );
        assert_eq!(RecordTimestampNs::new(i64::MAX).to_millis_exact(), None);
        assert_eq!(
            RecordTimestampNs::new(i64::MAX).to_millis_floor(),
            9_223_372_036_854
        );

        assert!(RecordTimestampNs::new(-1) < RecordTimestampNs::new(0));
        assert!(RecordTimestampNs::new(0) < RecordTimestampNs::new(1));
    }

    #[test]
    fn publish_record_timestamp_builders_preserve_headers() {
        let ts = RecordTimestampNs::new(-1_700_000_000_123_456);
        let without_header = PublishRecord::payload("t", 0, Bytes::from_static(b"p"))
            .header("trace-id", Bytes::from_static(b"abc"))
            .with_timestamp(ts);
        assert_eq!(without_header.timestamp, Some(ts));
        assert!(!without_header
            .headers
            .contains_key(HEADER_RECORD_TIMESTAMP_NS));
        assert_eq!(
            without_header.headers.get("trace-id").map(Bytes::as_ref),
            Some(&b"abc"[..])
        );

        let with_header = PublishRecord::payload("t", 0, Bytes::from_static(b"p"))
            .header("trace-id", Bytes::from_static(b"abc"))
            .with_timestamp_and_ns_header(ts);
        assert_eq!(with_header.timestamp, Some(ts));
        assert_eq!(
            with_header.headers.get("trace-id").map(Bytes::as_ref),
            Some(&b"abc"[..])
        );
        assert_eq!(
            with_header
                .headers
                .get(HEADER_RECORD_TIMESTAMP_NS)
                .map(Bytes::as_ref),
            Some(b"-1700000000123456".as_slice())
        );

        let msg = KafkaMessage {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            payload: Some(Bytes::from_static(b"p")),
            key: None,
            headers: with_header.headers,
            timestamp: ts.to_wire_datetime(),
        };
        assert_eq!(msg.header_timestamp_ns(), Some(ts));
    }
}
