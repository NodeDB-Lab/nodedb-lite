//! Durable timeseries outbound payloads and source admission.

use super::durable_queue::{
    DurableOutboundQueue, PayloadQueue, PendingPayload, PreparedQueueBatch, decode_payload,
    encode_payload,
};
use crate::{
    error::LiteError,
    storage::engine::StorageEngine,
    sync::stream_seq::{PendingStamp, StreamSeqTracker},
};
use nodedb_types::{Namespace, sync::wire::EngineKind, value::Value};
use std::sync::Arc;

#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingTimeseriesBatch {
    /// Monotonic batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Column names in schema order (mirrors `ColumnarSchema::columns`).
    pub column_names: Vec<String>,
    /// Rows in schema column order.
    pub rows: Vec<Vec<Value>>,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    pub seq: u64,
}

pub struct TimeseriesOutbound<S: StorageEngine> {
    queue: PayloadQueue<S, PendingTimeseriesBatch>,
}
impl<S: StorageEngine> TimeseriesOutbound<S> {
    pub fn is_full(&self) -> bool {
        self.queue.is_full()
    }

    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(storage, DurableOutboundQueue::<S>::DEFAULT_CAP).await
    }
    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        Ok(Self {
            queue: PayloadQueue::open(storage, Namespace::TimeseriesPending, cap).await?,
        })
    }
    pub async fn prepare_rows(
        &self,
        collection: &str,
        column_names: Vec<String>,
        rows: Vec<Vec<Value>>,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        self.queue
            .prepare(rows.len(), |ids| {
                rows.into_iter()
                    .zip(ids)
                    .map(|(row, id)| {
                        PendingTimeseriesBatch {
                            batch_id: *id,
                            collection: collection.into(),
                            column_names: column_names.clone(),
                            rows: vec![row],
                            seq: 0,
                        }
                        .encode()
                    })
                    .collect()
            })
            .await
    }
    /// Prepare every collection under one queue admission, preserving row order.
    pub async fn prepare_collections(
        &self,
        collections: Vec<(String, Vec<String>, Vec<Vec<Value>>)>,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        let count = collections.iter().try_fold(0usize, |count, (_, _, rows)| {
            count
                .checked_add(rows.len())
                .ok_or_else(|| LiteError::Backpressure {
                    detail: "timeseries replay row count exceeds usize: split the replay batch"
                        .into(),
                })
        })?;
        self.queue
            .prepare(count, |ids| {
                collections
                    .into_iter()
                    .flat_map(|(collection, column_names, rows)| {
                        rows.into_iter().map(move |row| PendingTimeseriesBatch {
                            batch_id: 0,
                            collection: collection.clone(),
                            column_names: column_names.clone(),
                            rows: vec![row],
                            seq: 0,
                        })
                    })
                    .zip(ids)
                    .map(|(mut batch, id)| {
                        batch.batch_id = *id;
                        batch.encode()
                    })
                    .collect()
            })
            .await
    }
    pub async fn enqueue_row(
        &self,
        collection: &str,
        column_names: Vec<String>,
        row: Vec<Value>,
    ) -> Result<(), LiteError> {
        self.prepare_rows(collection, column_names, vec![row])
            .await?
            .execute()
            .await
    }
    pub async fn drain_batch(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingTimeseriesBatch)>, LiteError> {
        self.queue.drain(limit).await
    }
    pub(crate) async fn stamp(
        &self,
        tracker: &StreamSeqTracker<S>,
        key: &[u8],
        batch: &PendingTimeseriesBatch,
    ) -> Result<PendingStamp, LiteError> {
        self.queue
            .stamp(tracker, EngineKind::Timeseries, key, batch)
            .await
    }
    pub async fn mark_in_flight(&self, batch: &PendingTimeseriesBatch) -> Result<(), LiteError> {
        self.queue.mark_in_flight(batch).await
    }
    /// Drop every queued batch of `collection`: Origin purged it.
    pub async fn discard_collection(&self, collection: &str) -> Result<usize, LiteError> {
        self.queue.discard_collection(collection).await
    }
    pub async fn clear_in_flight(&self) {
        self.queue.clear_in_flight().await
    }
    pub async fn len(&self) -> Result<u64, LiteError> {
        self.queue.queue.len().await
    }
    pub async fn is_empty(&self) -> Result<bool, LiteError> {
        self.queue.queue.is_empty().await
    }
    pub fn seal(&self) {
        self.queue.queue.seal();
    }
    pub async fn seal_and_drain(&self) {
        self.queue.queue.seal_and_drain().await;
    }
    pub(crate) async fn retire_applied_ack(
        &self,
        tracker: &StreamSeqTracker<S>,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        self.queue
            .retire_applied_ack(
                tracker,
                EngineKind::Timeseries,
                batch_id,
                collection,
                applied_seq,
            )
            .await
    }
}
impl PendingPayload for PendingTimeseriesBatch {
    fn batch_id(&self) -> u64 {
        self.batch_id
    }
    fn collection(&self) -> &str {
        &self.collection
    }
    fn seq(&self) -> u64 {
        self.seq
    }
    fn set_seq(&mut self, seq: u64) {
        self.seq = seq;
    }
    fn encode(&self) -> Result<Vec<u8>, LiteError> {
        encode_payload(self)
    }
    fn decode(payload: &[u8]) -> Result<Self, LiteError> {
        decode_payload(payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    #[tokio::test]
    async fn collection_replay_uses_one_admission_and_preserves_order() {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let queue = TimeseriesOutbound::open(storage).await.unwrap();
        let prepared = queue
            .prepare_collections(vec![
                (
                    "a".into(),
                    vec!["v".into()],
                    vec![vec![Value::Integer(1)], vec![Value::Integer(2)]],
                ),
                ("b".into(), vec!["n".into()], vec![vec![Value::Integer(3)]]),
            ])
            .await
            .unwrap();
        prepared.execute().await.unwrap();
        let drained = queue.drain_batch(3).await.unwrap();
        let identities: Vec<_> = drained
            .iter()
            .map(|(_, batch)| (batch.batch_id, batch.collection.as_str()))
            .collect();
        assert_eq!(identities, vec![(1, "a"), (2, "a"), (3, "b")]);
        assert_eq!(drained[1].1.rows, vec![vec![Value::Integer(2)]]);
        assert_eq!(drained[2].1.column_names, vec!["n"]);
    }
}
