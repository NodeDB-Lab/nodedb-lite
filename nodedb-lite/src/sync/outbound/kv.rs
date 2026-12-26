//! KV write outbound queue for Lite sync.
//!
//! Every KV write that reaches this replica's KV store is recorded here as
//! the row every KV read returns, `{key, value…}`, or as a delete. The push
//! loop sends each entry to Origin as a `KvPushMsg`, and Origin answers with
//! a `KvPushAckMsg`.
//!
//! # Durability and order
//!
//! One [`DurableOutboundQueue`] over [`Namespace::KvPushPending`] holds puts
//! and deletes together, so the queue order is the write order, and a delete
//! is never sent ahead of the put it follows. A KV write is `async`, so it
//! enqueues straight into durable storage. There is no staging buffer.
//!
//! # Identity
//!
//! An entry's batch ID is its durable key read as a big-endian `u64`. The
//! key is assigned once and survives a restart, so the ack of a push sent
//! before a restart still names the entry it acknowledges.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::sync::wire::KvPushOp;
use nodedb_types::value::Value;

use super::durable_queue::{
    DurableOutboundQueue, PayloadQueue, PendingPayload, PreparedQueueBatch, decode_payload,
    encode_payload,
};
use crate::error::LiteError;
use crate::query::kv_ops::body::kv_row_bytes;
use crate::storage::engine::StorageEngine;
use crate::sync::stream_seq::{PendingStamp, StreamSeqTracker};
use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape};
use nodedb_types::sync::wire::EngineKind;

/// The write a [`PendingKvWrite`] carries.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum PendingKvOp {
    /// Store `row`, the `{key, value…}` row as standard MessagePack.
    /// `expire_at_ms` is the absolute expiry, `0` for none.
    Put { row: Vec<u8>, expire_at_ms: u64 },
    /// Remove the key.
    Delete,
}

impl PendingKvOp {
    /// A put of the raw value `value` at `key`.
    ///
    /// The row is `{key, value}`. A UTF-8 value is a string, and any other
    /// value is binary, so the bytes reach Origin unchanged.
    pub fn put_raw(key: &[u8], value: &[u8], expire_at_ms: u64) -> Result<Self, LiteError> {
        let value = match std::str::from_utf8(value) {
            Ok(text) => Value::String(text.to_string()),
            Err(_) => Value::Bytes(value.to_vec()),
        };
        let mut row = HashMap::with_capacity(2);
        row.insert("value".to_string(), value);
        Self::put_row(key, row, expire_at_ms)
    }

    /// A put of the stored body `body` at `key`.
    ///
    /// A map or native body is a typed row, sent as the `{key, value…}` row
    /// Origin presents for it: a native body stays native, so every typed
    /// column reaches Origin with its type. A raw body is a raw value.
    pub fn put_stored(key: &[u8], body: &[u8], expire_at_ms: u64) -> Result<Self, LiteError> {
        match kv_body_shape(body) {
            KvBodyShape::Raw => Self::put_raw(key, body, expire_at_ms),
            KvBodyShape::Map | KvBodyShape::Native => Ok(Self::Put {
                row: kv_row_bytes(key, body)?,
                expire_at_ms,
            }),
        }
    }

    fn put_row(
        key: &[u8],
        mut row: HashMap<String, Value>,
        expire_at_ms: u64,
    ) -> Result<Self, LiteError> {
        row.entry("key".to_string())
            .or_insert_with(|| Value::String(String::from_utf8_lossy(key).into_owned()));
        let row = nodedb_types::value_to_msgpack(&Value::Object(row)).map_err(|e| {
            LiteError::Serialization {
                detail: format!("kv outbound row encode: {e}"),
            }
        })?;
        Ok(Self::Put { row, expire_at_ms })
    }

    /// The wire form of this write.
    pub fn to_wire(&self) -> KvPushOp {
        match self {
            Self::Put { row, expire_at_ms } => KvPushOp::Put {
                row: row.clone(),
                expire_at_ms: *expire_at_ms,
            },
            Self::Delete => KvPushOp::Delete,
        }
    }
}

/// One KV write awaiting sync to Origin.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingKvWrite {
    /// Persisted namespace-wide batch identity.
    pub batch_id: u64,
    /// Target KV collection.
    pub collection: String,
    /// The entry's key bytes.
    pub key: Vec<u8>,
    /// The write.
    pub op: PendingKvOp,
    /// Stable idempotent-producer seq. `0` until the first send assigns one.
    /// The assigned seq is persisted, so a re-send after a reconnect reuses
    /// it and Origin deduplicates.
    pub seq: u64,
}

impl PendingKvWrite {
    /// A write with no seq assigned yet.
    pub fn new(collection: &str, key: &[u8], op: PendingKvOp) -> Self {
        Self {
            batch_id: 0,
            collection: collection.to_string(),
            key: key.to_vec(),
            op,
            seq: 0,
        }
    }
}

pub struct KvOutbound<S: StorageEngine> {
    durable: PayloadQueue<S, PendingKvWrite>,
}
impl<S: StorageEngine> KvOutbound<S> {
    pub fn is_full(&self) -> bool {
        self.durable.is_full()
    }

    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(storage, DurableOutboundQueue::<S>::DEFAULT_CAP).await
    }
    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        Ok(Self {
            durable: PayloadQueue::open(storage, Namespace::KvPushPending, cap).await?,
        })
    }
    pub async fn prepare_writes(
        &self,
        writes: Vec<PendingKvWrite>,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        self.durable
            .prepare(writes.len(), |ids| {
                writes
                    .into_iter()
                    .zip(ids)
                    .map(|(mut write, id)| {
                        write.batch_id = *id;
                        write.seq = 0;
                        write.encode()
                    })
                    .collect()
            })
            .await
    }
    pub async fn enqueue(&self, write: &PendingKvWrite) -> Result<(), LiteError> {
        self.prepare_writes(vec![write.clone()])
            .await?
            .execute()
            .await
    }
    pub async fn ensure_room(&self, count: usize) -> Result<(), LiteError> {
        self.durable.queue.ensure_room(count).await
    }
    pub async fn drain(&self, limit: usize) -> Result<Vec<(Vec<u8>, PendingKvWrite)>, LiteError> {
        self.durable.drain(limit).await
    }
    pub(crate) async fn stamp(
        &self,
        tracker: &StreamSeqTracker<S>,
        key: &[u8],
        batch: &PendingKvWrite,
    ) -> Result<PendingStamp, LiteError> {
        self.durable
            .stamp(tracker, EngineKind::Kv, key, batch)
            .await
    }
    pub async fn mark_in_flight(&self, batch: &PendingKvWrite) -> Result<(), LiteError> {
        self.durable.mark_in_flight(batch).await
    }
    pub(crate) async fn retire_applied(
        &self,
        tracker: &StreamSeqTracker<S>,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        self.durable
            .retire_applied(tracker, EngineKind::Kv, batch_id, collection, applied_seq)
            .await
    }
    /// Drop every queued write of `collection`: Origin purged it.
    pub async fn discard_collection(&self, collection: &str) -> Result<usize, LiteError> {
        self.durable.discard_collection(collection).await
    }
    pub async fn clear_in_flight(&self) {
        self.durable.clear_in_flight().await
    }
    /// The keys of `collection` with a write still queued for Origin, sent
    /// or not. A replace from Origin keeps these rows: Origin has not seen
    /// the write yet.
    pub async fn pending_keys(
        &self,
        collection: &str,
    ) -> Result<std::collections::HashSet<Vec<u8>>, LiteError> {
        let mut keys = std::collections::HashSet::new();
        for payload in self.durable.queue.payloads().await? {
            let write = PendingKvWrite::decode(&payload)?;
            if write.collection == collection {
                keys.insert(write.key);
            }
        }
        Ok(keys)
    }
    pub async fn pending_count(&self) -> Result<u64, LiteError> {
        self.durable.queue.len().await
    }
    pub fn seal(&self) {
        self.durable.queue.seal();
    }
    pub async fn seal_and_drain(&self) {
        self.durable.queue.seal_and_drain().await;
    }
}
impl PendingPayload for PendingKvWrite {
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
pub fn kv_batch_id(key: &[u8]) -> Result<u64, LiteError> {
    let bytes: [u8; 8] = key.try_into().map_err(|_| LiteError::Corrupted {
        detail: "KV outbound key requires eight bytes: restore a valid backup".into(),
    })?;
    Ok(u64::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row_of(op: &PendingKvOp) -> Value {
        match op {
            PendingKvOp::Put { row, .. } => nodedb_types::decode_object(row).expect("row"),
            PendingKvOp::Delete => panic!("expected a put"),
        }
    }

    #[test]
    fn a_raw_value_becomes_the_key_value_row() {
        let op = PendingKvOp::put_raw(b"k1", b"v1", 0).expect("row");
        let row = row_of(&op);
        assert_eq!(row.get("key"), Some(&Value::String("k1".into())));
        assert_eq!(row.get("value"), Some(&Value::String("v1".into())));
        let expected = nodedb_query::msgpack_scan::kv_row_msgpack("k1", b"v1").expect("row");
        assert_eq!(nodedb_types::decode_object(&expected).expect("row"), row);
    }

    #[test]
    fn a_native_body_crosses_as_a_native_row() {
        let columns = HashMap::from([(
            "amount".to_string(),
            Value::Decimal("5.25".parse().expect("decimal")),
        )]);
        let body = zerompk::to_msgpack_vec(&Value::Object(columns)).expect("native body");
        let op = PendingKvOp::put_stored(b"k5", &body, 0).expect("row");
        let PendingKvOp::Put { row, .. } = &op else {
            panic!("expected a put");
        };
        let view = nodedb_types::ObjectView::new(row).expect("object row");
        assert_eq!(view.format(), nodedb_types::ObjectFormat::Native);
        let row = row_of(&op);
        assert_eq!(
            row.get("amount"),
            Some(&Value::Decimal("5.25".parse().expect("decimal")))
        );
        assert_eq!(row.get("key"), Some(&Value::String("k5".into())));
    }

    #[test]
    fn a_binary_value_crosses_as_bytes() {
        let op = PendingKvOp::put_raw(b"k1", &[0xff, 0xfe], 0).expect("row");
        assert_eq!(
            row_of(&op).get("value"),
            Some(&Value::Bytes(vec![0xff, 0xfe]))
        );
    }

    #[test]
    fn a_typed_body_becomes_its_column_row_with_the_key() {
        let mut columns = HashMap::new();
        columns.insert("n".to_string(), Value::Integer(8));
        let body = nodedb_types::value_to_msgpack(&Value::Object(columns)).expect("body");
        let op = PendingKvOp::put_stored(b"k3", &body, 0).expect("row");
        let row = row_of(&op);
        assert_eq!(row.get("n"), Some(&Value::Integer(8)));
        assert_eq!(row.get("key"), Some(&Value::String("k3".into())));
    }

    #[test]
    fn a_raw_stored_body_becomes_the_value_row() {
        let op = PendingKvOp::put_stored(b"k4", b"12", 0).expect("row");
        assert_eq!(row_of(&op).get("value"), Some(&Value::String("12".into())));
    }
}
