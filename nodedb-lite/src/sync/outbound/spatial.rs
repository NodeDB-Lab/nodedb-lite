//! Spatial geometry insert/delete outbound queue for Lite sync.
//!
//! # Durability
//!
//! Two [`DurableOutboundQueue`]s (one per op-kind) back this outbound:
//! [`Namespace::SpatialInsertPending`] and [`Namespace::SpatialDeletePending`].
//!
//! # Staging + spill model (no `block_on`)
//!
//! `spatial_insert` and `spatial_delete` are sync methods on `NodeDbLite`.
//! They cannot `.await` a storage write. Instead they push to a bounded
//! in-memory [`PendingQueue`] (staging buffer). The async `flush()` path
//! drains the staging buffer and spills entries to the durable queues.
//!
//! If the staging buffer reaches `STAGING_CAP` entries before the next flush,
//! new enqueues are dropped with a `warn!` — the geometry is already durable
//! in the local R-tree; Origin will see it on the next full catch-up.
//!
//! The push transport calls [`drain_inserts`] / [`drain_deletes`] which reads
//! from the durable queues. [`ack_insert_keys`] / [`ack_delete_keys`] delete
//! confirmed entries by key.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nodedb_types::Namespace;
use tokio::sync::Mutex;

use super::durable_queue::{DurableOutboundQueue, PendingPayload};
use super::queue::PendingQueue;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// Maximum number of entries that may accumulate in the in-memory staging
/// buffer between flush cycles.
const STAGING_CAP: usize = 4_096;

/// A single pending spatial insert operation awaiting sync to Origin.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingSpatialInsert {
    /// Monotonic batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Geometry field name.
    pub field: String,
    /// Document ID.
    pub doc_id: String,
    /// MessagePack-serialised `nodedb_types::geometry::SridGeometry`:
    /// `[srid, geometry, z | nil, m | nil]`, the form Origin decodes.
    pub geometry_bytes: Vec<u8>,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    pub seq: u64,
}

/// A single pending spatial delete operation awaiting sync to Origin.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingSpatialDelete {
    /// Monotonic batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Geometry field name.
    pub field: String,
    /// Document ID.
    pub doc_id: String,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    pub seq: u64,
}

/// Durable outbound queue for spatial insert and delete sync.
///
/// Held as `Arc<SpatialOutbound<S>>` by `NodeDbLite` and shared with the sync
/// transport. The inner storage is accessed only for `flush_staging()` (from
/// the auto-flush timer) and `drain_inserts` / `drain_deletes` / `ack_*`
/// (from the async sync transport task).
pub struct SpatialOutbound<S: StorageEngine> {
    /// In-memory staging buffer for insert ops (filled synchronously).
    staging_inserts: PendingQueue<PendingSpatialInsert>,
    /// In-memory staging buffer for delete ops (filled synchronously).
    staging_deletes: PendingQueue<PendingSpatialDelete>,
    /// Durable FIFO queue for insert ops.
    durable_inserts: DurableOutboundQueue<S>,
    /// Durable FIFO queue for delete ops.
    durable_deletes: DurableOutboundQueue<S>,
    /// batch_id → durable_key for in-flight insert entries.
    in_flight_inserts: Mutex<HashMap<u64, Vec<u8>>>,
    /// batch_id → durable_key for in-flight delete entries.
    in_flight_deletes_map: Mutex<HashMap<u64, Vec<u8>>>,
}

impl<S: StorageEngine> SpatialOutbound<S> {
    /// Open durable queues backed by [`Namespace::SpatialInsertPending`] and
    /// [`Namespace::SpatialDeletePending`].
    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(storage, DurableOutboundQueue::<S>::DEFAULT_CAP).await
    }

    /// Open with a custom cap (useful for tests with small limits).
    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        let durable_inserts = DurableOutboundQueue::open_with_cap(
            Arc::clone(&storage),
            Namespace::SpatialInsertPending,
            cap,
        )
        .await?;
        let durable_deletes = DurableOutboundQueue::open_with_cap(
            Arc::clone(&storage),
            Namespace::SpatialDeletePending,
            cap,
        )
        .await?;
        Ok(Self {
            staging_inserts: PendingQueue::new(),
            staging_deletes: PendingQueue::new(),
            durable_inserts,
            durable_deletes,
            in_flight_inserts: Mutex::new(HashMap::new()),
            in_flight_deletes_map: Mutex::new(HashMap::new()),
        })
    }

    /// Synchronously stage a spatial insert entry.
    ///
    /// Serialises the geometry to MessagePack; drops the entry with a `warn!`
    /// if serialisation fails or the staging buffer is at [`STAGING_CAP`].
    pub fn stage_insert(
        &self,
        collection: &str,
        field: &str,
        doc_id: &str,
        geometry: &nodedb_types::geometry::SridGeometry,
    ) {
        if self.staging_inserts.len() >= STAGING_CAP {
            tracing::warn!(
                collection,
                field,
                doc_id,
                "spatial_outbound: staging buffer full; dropping insert sync entry \
                 (will re-sync on next catch-up)"
            );
            return;
        }
        let geometry_bytes = match zerompk::to_msgpack_vec(geometry) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    collection,
                    field,
                    doc_id,
                    error = %e,
                    "spatial_outbound: failed to serialise geometry; skipping sync enqueue"
                );
                return;
            }
        };
        self.staging_inserts.push(PendingSpatialInsert {
            batch_id: 0,
            collection: collection.to_string(),
            field: field.to_string(),
            doc_id: doc_id.to_string(),
            geometry_bytes,
            seq: 0,
        });
    }

    /// Synchronously stage a spatial delete entry.
    ///
    /// Drops the entry with a `warn!` if the staging buffer is at
    /// [`STAGING_CAP`].
    pub fn stage_delete(&self, collection: &str, field: &str, doc_id: &str) {
        if self.staging_deletes.len() >= STAGING_CAP {
            tracing::warn!(
                collection,
                field,
                doc_id,
                "spatial_outbound: staging buffer full; dropping delete sync entry \
                 (will re-sync on next catch-up)"
            );
            return;
        }
        self.staging_deletes.push(PendingSpatialDelete {
            batch_id: 0,
            collection: collection.to_string(),
            field: field.to_string(),
            doc_id: doc_id.to_string(),
            seq: 0,
        });
    }

    /// Spill staged entries to durable storage.
    ///
    /// Called from the async `flush()` path (~every second). Drains the
    /// in-memory staging buffers and appends each entry to the durable queues.
    /// Returns [`LiteError::Backpressure`] on the first entry that cannot be
    /// enqueued (durable queue at cap); remaining staged entries are re-queued
    /// at the head of the staging buffer.
    pub async fn flush_staging(&self) -> Result<(), LiteError> {
        // Spill insert staging.
        let staged_inserts = self.staging_inserts.drain();
        let mut failed_inserts: Vec<PendingSpatialInsert> = Vec::new();
        let mut backpressure: Option<LiteError> = None;
        for entry in staged_inserts {
            if backpressure.is_some() {
                failed_inserts.push(entry);
                continue;
            }
            let persisted = async {
                self.durable_inserts
                    .prepare(1, |ids| {
                        ids.iter()
                            .map(|id| {
                                let mut pending = entry.clone();
                                pending.batch_id = *id;
                                pending.encode()
                            })
                            .collect()
                    })
                    .await?
                    .execute()
                    .await
            }
            .await;
            match persisted {
                Ok(()) => {}
                Err(e) => {
                    failed_inserts.push(entry);
                    backpressure = Some(e);
                }
            }
        }
        for entry in failed_inserts.into_iter().rev() {
            self.staging_inserts.requeue(entry);
        }

        // Spill delete staging.
        let staged_deletes = self.staging_deletes.drain();
        let mut failed_deletes: Vec<PendingSpatialDelete> = Vec::new();
        for entry in staged_deletes {
            if backpressure.is_some() {
                failed_deletes.push(entry);
                continue;
            }
            let persisted = async {
                self.durable_deletes
                    .prepare(1, |ids| {
                        ids.iter()
                            .map(|id| {
                                let mut pending = entry.clone();
                                pending.batch_id = *id;
                                pending.encode()
                            })
                            .collect()
                    })
                    .await?
                    .execute()
                    .await
            }
            .await;
            match persisted {
                Ok(()) => {}
                Err(e) => {
                    failed_deletes.push(entry);
                    backpressure = Some(e);
                }
            }
        }
        for entry in failed_deletes.into_iter().rev() {
            self.staging_deletes.requeue(entry);
        }

        match backpressure {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Drain up to `limit` pending inserts in FIFO order, skipping in-flight
    /// entries (sent but not yet acked by Origin).
    ///
    /// Returns `(durable_key, insert)` pairs. On send success, call
    /// [`mark_insert_in_flight`]. The durable entry is deleted only on Origin
    /// ack via [`ack_insert_in_flight`].
    pub async fn drain_inserts(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingSpatialInsert)>, LiteError> {
        // Spill staged entries every drain tick so replication doesn't depend on
        // the auto-flush timer (absent in direct library/test usage).
        if let Err(e) = self.flush_staging().await {
            tracing::debug!(error = %e, "spatial_outbound: staging spill backpressured");
        }
        let in_flight = self.in_flight_inserts.lock().await;
        let pairs = self.durable_inserts.drain_batch(limit).await?;
        let in_flight_keys: HashSet<&[u8]> = in_flight.values().map(Vec::as_slice).collect();
        let mut out = Vec::with_capacity(pairs.len());
        for (key, payload) in pairs {
            if in_flight_keys.contains(key.as_slice()) {
                continue;
            }
            let entry: PendingSpatialInsert =
                zerompk::from_msgpack(&payload).map_err(|e| LiteError::Serialization {
                    detail: format!("spatial insert outbound decode: {e}"),
                })?;
            out.push((key, entry));
        }
        Ok(out)
    }

    /// Drain up to `limit` pending deletes in FIFO order, skipping in-flight
    /// entries.
    ///
    /// Returns `(durable_key, delete)` pairs. On send success, call
    /// [`mark_delete_in_flight`]. The durable entry is deleted only on Origin
    /// ack via [`ack_delete_in_flight`].
    pub async fn drain_deletes(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingSpatialDelete)>, LiteError> {
        if let Err(e) = self.flush_staging().await {
            tracing::debug!(error = %e, "spatial_outbound: staging spill backpressured");
        }
        let in_flight = self.in_flight_deletes_map.lock().await;
        let pairs = self.durable_deletes.drain_batch(limit).await?;
        let in_flight_keys: HashSet<&[u8]> = in_flight.values().map(Vec::as_slice).collect();
        let mut out = Vec::with_capacity(pairs.len());
        for (key, payload) in pairs {
            if in_flight_keys.contains(key.as_slice()) {
                continue;
            }
            let entry: PendingSpatialDelete =
                zerompk::from_msgpack(&payload).map_err(|e| LiteError::Serialization {
                    detail: format!("spatial delete outbound decode: {e}"),
                })?;
            out.push((key, entry));
        }
        Ok(out)
    }

    /// Record that an insert has been sent to Origin and is awaiting its ack.
    pub async fn mark_insert_in_flight(&self, batch_id: u64, durable_key: Vec<u8>) {
        self.in_flight_inserts
            .lock()
            .await
            .insert(batch_id, durable_key);
    }

    /// Remove the in-flight record for an insert and return its durable key.
    pub async fn ack_insert_in_flight(&self, batch_id: u64) -> Option<Vec<u8>> {
        self.in_flight_inserts.lock().await.remove(&batch_id)
    }

    /// Record that a delete has been sent to Origin and is awaiting its ack.
    pub async fn mark_delete_in_flight(&self, batch_id: u64, durable_key: Vec<u8>) {
        self.in_flight_deletes_map
            .lock()
            .await
            .insert(batch_id, durable_key);
    }

    /// Remove the in-flight record for a delete and return its durable key.
    pub async fn ack_delete_in_flight(&self, batch_id: u64) -> Option<Vec<u8>> {
        self.in_flight_deletes_map.lock().await.remove(&batch_id)
    }

    /// Drop every staged and queued insert and delete of `collection`, and
    /// their in-flight records: Origin purged it. Returns the number dropped
    /// from the durable queues.
    pub async fn discard_collection(&self, collection: &str) -> Result<usize, LiteError> {
        self.staging_inserts
            .retain(|entry| entry.collection != collection);
        self.staging_deletes
            .retain(|entry| entry.collection != collection);
        let inserts = self
            .durable_inserts
            .discard_collection::<PendingSpatialInsert>(collection)
            .await?;
        let deletes = self
            .durable_deletes
            .discard_collection::<PendingSpatialDelete>(collection)
            .await?;
        {
            let mut in_flight = self.in_flight_inserts.lock().await;
            for batch_id in &inserts {
                in_flight.remove(batch_id);
            }
        }
        let mut in_flight = self.in_flight_deletes_map.lock().await;
        for batch_id in &deletes {
            in_flight.remove(batch_id);
        }
        Ok(inserts.len() + deletes.len())
    }

    /// Clear all in-flight records on reconnect so entries are re-drained.
    pub async fn clear_in_flight(&self) {
        self.in_flight_inserts.lock().await.clear();
        self.in_flight_deletes_map.lock().await.clear();
    }

    /// Delete the durable insert entries identified by `keys` (Origin ack path).
    pub async fn ack_insert_keys(&self, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        for key in keys {
            self.durable_inserts
                .retire_spatial_key::<PendingSpatialInsert>(key)
                .await?;
        }
        Ok(())
    }

    /// Delete the durable delete entries identified by `keys` (Origin ack path).
    pub async fn ack_delete_keys(&self, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        for key in keys {
            self.durable_deletes
                .retire_spatial_key::<PendingSpatialDelete>(key)
                .await?;
        }
        Ok(())
    }

    /// Update the durable insert payload for `key` with the new seq.
    pub async fn update_insert_entry(
        &self,
        key: &[u8],
        insert: &PendingSpatialInsert,
    ) -> Result<(), LiteError> {
        self.durable_inserts
            .persist_spatial_stamp(key, insert)
            .await
    }

    /// Update the durable delete payload for `key` with the new seq.
    pub async fn update_delete_entry(
        &self,
        key: &[u8],
        delete: &PendingSpatialDelete,
    ) -> Result<(), LiteError> {
        self.durable_deletes
            .persist_spatial_stamp(key, delete)
            .await
    }

    pub fn seal(&self) {
        self.durable_inserts.seal();
        self.durable_deletes.seal();
    }
    pub async fn seal_and_drain(&self) {
        self.seal();
        self.durable_inserts.seal_and_drain().await;
        self.durable_deletes.seal_and_drain().await;
    }

    /// Number of pending insert entries in durable storage.
    pub async fn pending_insert_count(&self) -> Result<u64, LiteError> {
        self.durable_inserts.len().await
    }

    /// Number of pending delete entries in durable storage.
    pub async fn pending_delete_count(&self) -> Result<u64, LiteError> {
        self.durable_deletes.len().await
    }
}

#[path = "spatial/payload.rs"]
mod payload;

#[cfg(test)]
#[path = "spatial/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "spatial/persistence_tests.rs"]
mod persistence_tests;
