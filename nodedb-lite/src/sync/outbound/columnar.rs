//! Durable columnar outbound payloads and source admission.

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
pub struct PendingColumnarBatch {
    /// Namespace-wide durable batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Rows in schema column order, one `Vec<Value>` per row.
    pub rows: Vec<Vec<Value>>,
    /// MessagePack-serialized `ColumnarSchema` hint. May be empty.
    pub schema_bytes: Vec<u8>,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    pub seq: u64,
}

pub struct ColumnarOutbound<S: StorageEngine> {
    queue: PayloadQueue<S, PendingColumnarBatch>,
}
impl<S: StorageEngine> ColumnarOutbound<S> {
    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(storage, DurableOutboundQueue::<S>::DEFAULT_CAP).await
    }
    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        Ok(Self {
            queue: PayloadQueue::open(storage, Namespace::ColumnarPending, cap).await?,
        })
    }
    pub async fn prepare_rows(
        &self,
        collection: &str,
        rows: Vec<Vec<Value>>,
        schema_bytes: Vec<u8>,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        self.queue
            .prepare(rows.len(), |ids| {
                rows.into_iter()
                    .zip(ids)
                    .map(|(row, id)| {
                        PendingColumnarBatch {
                            batch_id: *id,
                            collection: collection.into(),
                            rows: vec![row],
                            schema_bytes: schema_bytes.clone(),
                            seq: 0,
                        }
                        .encode()
                    })
                    .collect()
            })
            .await
    }
    pub async fn enqueue_row(
        &self,
        collection: &str,
        row: Vec<Value>,
        schema_bytes: Vec<u8>,
    ) -> Result<(), LiteError> {
        self.prepare_rows(collection, vec![row], schema_bytes)
            .await?
            .execute()
            .await
    }
    pub async fn drain_batch(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingColumnarBatch)>, LiteError> {
        self.queue.drain(limit).await
    }
    pub(crate) async fn stamp(
        &self,
        tracker: &StreamSeqTracker<S>,
        key: &[u8],
        batch: &PendingColumnarBatch,
    ) -> Result<PendingStamp, LiteError> {
        self.queue
            .stamp(tracker, EngineKind::Columnar, key, batch)
            .await
    }
    pub async fn mark_in_flight(&self, batch: &PendingColumnarBatch) -> Result<(), LiteError> {
        self.queue.mark_in_flight(batch).await
    }
    pub(crate) async fn retire_applied(
        &self,
        tracker: &StreamSeqTracker<S>,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        self.queue
            .retire_applied(
                tracker,
                EngineKind::Columnar,
                batch_id,
                collection,
                applied_seq,
            )
            .await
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
}
impl PendingPayload for PendingColumnarBatch {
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
