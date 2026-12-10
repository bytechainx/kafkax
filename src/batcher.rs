//! 生产者自动攒批状态：按 `(topic, partition)` 攒记录，等满
//! `batch_max_records` 或超过 `batch_max_wait` 由调用方排空提交。
//!
//! 本模块只持有待提交记录与各自的 oneshot 回执，不接触 broker——
//! 实际 produce 由持有 [`crate::KafkaPool`] 的调用方执行
//! （见 `producer::KafkaProducer::publish` 的攒批路径）。这样
//! `KafkaPool → batcher` 不构成引用环。

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{oneshot, Mutex};

use crate::error::KafkaResult;
use crate::message::{Delivery, PublishRecord};

/// 一条待提交记录及其调用方回执。
pub(crate) struct PendingRecord {
    /// 原始发布记录（topic / partition / payload / key / headers）。
    pub(crate) record: PublishRecord,
    /// broker 确认（或失败）后回填 `Delivery` 的通道。
    pub(crate) reply: oneshot::Sender<KafkaResult<Delivery>>,
}

/// 攒批分组键。
pub(crate) type BatchKey = (String, i32);

/// 攒批分组：键 → 按入队顺序排列的待提交记录。
pub(crate) type PendingGroups = HashMap<BatchKey, Vec<PendingRecord>>;

/// 池级攒批状态（`Arc` 共享给所有 `KafkaProducer` 句柄）。
///
/// 不实现 `Debug`：`PendingRecord` 内含 oneshot 发送端，无可读调试形态；
/// `PoolInner` 的 `Debug` 为手写实现，不依赖本类型。
#[derive(Default)]
pub(crate) struct BatchState {
    inner: Mutex<BatchInner>,
}

#[derive(Default)]
struct BatchInner {
    /// `(topic, partition)` → 待提交队列（保持入队顺序）。
    groups: PendingGroups,
    /// 全部分组的待提交总数（触发 `batch_max_records` 阈值判断）。
    total: usize,
}

impl BatchState {
    /// 新建空状态。
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// 入队一条记录，返回入队后的全局待提交总数。
    pub(crate) async fn push(&self, key: BatchKey, pending: PendingRecord) -> usize {
        let mut inner = self.inner.lock().await;
        inner.groups.entry(key).or_default().push(pending);
        inner.total += 1;
        inner.total
    }

    /// 当前全局待提交总数。
    pub(crate) async fn total(&self) -> usize {
        self.inner.lock().await.total
    }

    /// 排空全部待提交记录（按分组整体取出，组内顺序不变）。
    /// 返回 `(分组, 排空条数)`；无待提交时返回空 map 与 0。
    pub(crate) async fn take_all(&self) -> (PendingGroups, usize) {
        let mut inner = self.inner.lock().await;
        let total = inner.total;
        let groups = std::mem::take(&mut inner.groups);
        inner.total = 0;
        (groups, total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending() -> PendingRecord {
        let (reply, _rx) = oneshot::channel();
        PendingRecord {
            record: PublishRecord::payload("t", 0, bytes::Bytes::from_static(b"x")),
            reply,
        }
    }

    #[tokio::test]
    async fn push_take_preserves_group_order_and_total() {
        let state = BatchState::new();
        assert_eq!(state.total().await, 0);
        assert_eq!(state.push(("t".into(), 0), pending()).await, 1);
        assert_eq!(state.push(("t".into(), 0), pending()).await, 2);
        assert_eq!(state.push(("t".into(), 1), pending()).await, 3);

        let (groups, total) = state.take_all().await;
        assert_eq!(total, 3);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[&("t".to_string(), 0)].len(), 2);
        assert_eq!(groups[&("t".to_string(), 1)].len(), 1);
        assert_eq!(state.total().await, 0);

        // 排空后再次 take 为空。
        let (groups, total) = state.take_all().await;
        assert!(groups.is_empty());
        assert_eq!(total, 0);
    }
}
