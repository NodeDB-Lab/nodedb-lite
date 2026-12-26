//! Durable columnar outbound payloads and source admission.
//!
//! One queue holds a collection's inserts and deletes under one ID order.
//! The push loop drains in ID order, and each entry takes its seq at first
//! send from the collection's columnar stream. So the seq order is the
//! local commit order.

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

/// Most keys one delete entry carries.
pub const DELETE_KEYS_PER_ENTRY: usize = 1024;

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

/// One queued columnar delete: row keys to remove, or a truncate.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingColumnarDelete {
    /// Namespace-wide durable batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// The keys to remove, or a truncate.
    pub op: PendingColumnarDeleteOp,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned.
    /// The first drain assigns it and persists it, so a re-send reuses it.
    pub seq: u64,
}

/// The mutation a [`PendingColumnarDelete`] applies.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum PendingColumnarDeleteOp {
    /// Remove the rows with these keys. A one-column key is that column's
    /// value. A composite key is a `Value::Array` of every key column, in
    /// schema column order.
    Keys(Vec<Value>),
    /// Remove every row of the collection.
    Truncate {
        /// Remove every row version of a bitemporal collection with its rows.
        /// Without it, a bitemporal collection closes each current row and
        /// keeps its versions. Origin requires `Admin` for an erase.
        erase_history: bool,
    },
}

/// The truncate one columnar commit queues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnarTruncate {
    /// The truncate erases the history of a bitemporal collection.
    pub erase_history: bool,
}

/// One entry of the columnar queue: an insert or a delete.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum PendingColumnarEntry {
    /// Rows to insert.
    Insert(PendingColumnarBatch),
    /// Keys to remove, or a truncate.
    Delete(PendingColumnarDelete),
}

impl PendingColumnarEntry {
    /// The namespace-wide durable batch ID.
    pub fn batch_id(&self) -> u64 {
        match self {
            Self::Insert(batch) => batch.batch_id,
            Self::Delete(delete) => delete.batch_id,
        }
    }
    /// The collection the entry writes.
    pub fn collection(&self) -> &str {
        match self {
            Self::Insert(batch) => &batch.collection,
            Self::Delete(delete) => &delete.collection,
        }
    }
    /// The stream seq. 0 until the first send stamps it.
    pub fn seq(&self) -> u64 {
        match self {
            Self::Insert(batch) => batch.seq,
            Self::Delete(delete) => delete.seq,
        }
    }
    fn set_batch_id(&mut self, batch_id: u64) {
        match self {
            Self::Insert(batch) => batch.batch_id = batch_id,
            Self::Delete(delete) => delete.batch_id = batch_id,
        }
    }
}

/// The outbound entries of one columnar commit.
///
/// The entries queue in this order: the truncate, then the deletes, then the
/// inserts. Origin skips a delete of a key it does not hold.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnarOutboundPlan {
    /// The truncate of the commit. `None` when the commit truncated nothing.
    pub truncate: Option<ColumnarTruncate>,
    /// The keys of every row the commit ended, deduplicated, in first-seen
    /// order.
    pub deletes: Vec<Value>,
    /// The rows the commit wrote after the last delete of their key, in
    /// schema column order.
    pub inserts: Vec<Vec<Value>>,
    /// MessagePack-serialized `ColumnarSchema` hint for the inserts. Empty
    /// when the caller has none.
    pub schema_bytes: Vec<u8>,
}

impl ColumnarOutboundPlan {
    /// The number of queue entries the plan takes: one truncate, one delete
    /// entry per [`DELETE_KEYS_PER_ENTRY`] keys, one insert entry per row.
    pub fn entry_count(&self) -> usize {
        usize::from(self.truncate.is_some())
            + self.deletes.len().div_ceil(DELETE_KEYS_PER_ENTRY)
            + self.inserts.len()
    }
    /// The plan queues no entry.
    pub fn is_empty(&self) -> bool {
        self.entry_count() == 0
    }
}

pub struct ColumnarOutbound<S: StorageEngine> {
    queue: PayloadQueue<S, PendingColumnarEntry>,
}
impl<S: StorageEngine> ColumnarOutbound<S> {
    pub fn is_full(&self) -> bool {
        self.queue.is_full()
    }

    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(storage, DurableOutboundQueue::<S>::DEFAULT_CAP).await
    }
    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        Ok(Self {
            queue: PayloadQueue::open(storage, Namespace::ColumnarPending, cap).await?,
        })
    }
    /// Prepare the entries of `plan` for `collection`, for one source batch.
    ///
    /// Each entry takes one ID, in plan order. Fails with `Backpressure`
    /// when the queue has no room for every entry. A refusal prepares
    /// nothing.
    pub async fn prepare_ops(
        &self,
        collection: &str,
        plan: ColumnarOutboundPlan,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        let entries = plan_entries(collection, plan);
        self.queue
            .prepare(entries.len(), |ids| {
                entries
                    .into_iter()
                    .zip(ids)
                    .map(|(mut entry, id)| {
                        entry.set_batch_id(*id);
                        entry.encode()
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
        let plan = ColumnarOutboundPlan {
            inserts: vec![row],
            schema_bytes,
            ..ColumnarOutboundPlan::default()
        };
        self.prepare_ops(collection, plan).await?.execute().await
    }
    /// Stage the removal of every queued entry of `collection`, sent or
    /// not, for a source batch that drops the collection.
    pub async fn prepare_discard(
        &self,
        collection: &str,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        self.queue.queue.prepare_discard(collection).await
    }
    pub async fn drain_batch(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingColumnarEntry)>, LiteError> {
        self.queue.drain(limit).await
    }
    pub(crate) async fn stamp(
        &self,
        tracker: &StreamSeqTracker<S>,
        key: &[u8],
        batch: &PendingColumnarEntry,
    ) -> Result<PendingStamp, LiteError> {
        self.queue
            .stamp(tracker, EngineKind::Columnar, key, batch)
            .await
    }
    pub async fn mark_in_flight(&self, batch: &PendingColumnarEntry) -> Result<(), LiteError> {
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

/// The entries of `plan` in queue order, each with batch ID 0 and seq 0.
fn plan_entries(collection: &str, plan: ColumnarOutboundPlan) -> Vec<PendingColumnarEntry> {
    let ColumnarOutboundPlan {
        truncate,
        deletes,
        inserts,
        schema_bytes,
    } = plan;
    let delete = |op| {
        PendingColumnarEntry::Delete(PendingColumnarDelete {
            batch_id: 0,
            collection: collection.into(),
            op,
            seq: 0,
        })
    };
    let mut entries = Vec::new();
    if let Some(ColumnarTruncate { erase_history }) = truncate {
        entries.push(delete(PendingColumnarDeleteOp::Truncate { erase_history }));
    }
    for keys in deletes.chunks(DELETE_KEYS_PER_ENTRY) {
        entries.push(delete(PendingColumnarDeleteOp::Keys(keys.to_vec())));
    }
    for row in inserts {
        entries.push(PendingColumnarEntry::Insert(PendingColumnarBatch {
            batch_id: 0,
            collection: collection.into(),
            rows: vec![row],
            schema_bytes: schema_bytes.clone(),
            seq: 0,
        }));
    }
    entries
}

impl PendingPayload for PendingColumnarEntry {
    fn batch_id(&self) -> u64 {
        PendingColumnarEntry::batch_id(self)
    }
    fn collection(&self) -> &str {
        PendingColumnarEntry::collection(self)
    }
    fn seq(&self) -> u64 {
        PendingColumnarEntry::seq(self)
    }
    fn set_seq(&mut self, seq: u64) {
        match self {
            Self::Insert(batch) => batch.seq = seq,
            Self::Delete(delete) => delete.seq = seq,
        }
    }
    fn encode(&self) -> Result<Vec<u8>, LiteError> {
        encode_payload(self)
    }
    fn decode(payload: &[u8]) -> Result<Self, LiteError> {
        decode_payload(payload)
    }
}
