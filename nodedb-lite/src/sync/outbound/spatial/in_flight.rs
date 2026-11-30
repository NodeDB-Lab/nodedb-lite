// SPDX-License-Identifier: Apache-2.0

//! In-flight spatial outbound tracking and peek/retire correlation.

use std::collections::{HashMap, hash_map::Entry};

use tokio::sync::Mutex;

use super::{PendingSpatialDelete, PendingSpatialInsert, SpatialOutbound};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

async fn complete_in_flight_entry(
    map: &Mutex<HashMap<u64, Vec<u8>>>,
    batch_id: u64,
    durable_key: &[u8],
) {
    if let Entry::Occupied(entry) = map.lock().await.entry(batch_id)
        && entry.get().as_slice() == durable_key
    {
        entry.remove();
    }
}

impl<S: StorageEngine> SpatialOutbound<S> {
    /// Record that an insert has been sent to Origin and is awaiting its ack.
    pub async fn mark_insert_in_flight(&self, batch_id: u64, durable_key: Vec<u8>) {
        self.in_flight_inserts
            .lock()
            .await
            .insert(batch_id, durable_key);
    }

    /// Read the durable insert entry currently marked in flight for `batch_id`.
    pub async fn in_flight_insert(
        &self,
        batch_id: u64,
    ) -> Result<Option<PendingSpatialInsert>, LiteError> {
        let Some(key) = self.in_flight_insert_key(batch_id).await else {
            return Ok(None);
        };
        self.durable_inserts.read_spatial_key(&key).await
    }

    /// Return the durable key for an in-flight insert without removing it.
    pub async fn in_flight_insert_key(&self, batch_id: u64) -> Option<Vec<u8>> {
        self.in_flight_inserts.lock().await.get(&batch_id).cloned()
    }

    /// Remove the in-flight insert record for `batch_id` if it still maps to `durable_key`.
    pub async fn complete_insert_in_flight(&self, batch_id: u64, durable_key: &[u8]) {
        complete_in_flight_entry(&self.in_flight_inserts, batch_id, durable_key).await;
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

    /// Read the durable delete entry currently marked in flight for `batch_id`.
    pub async fn in_flight_delete(
        &self,
        batch_id: u64,
    ) -> Result<Option<PendingSpatialDelete>, LiteError> {
        let Some(key) = self.in_flight_delete_key(batch_id).await else {
            return Ok(None);
        };
        self.durable_deletes.read_spatial_key(&key).await
    }

    /// Return the durable key for an in-flight delete without removing it.
    pub async fn in_flight_delete_key(&self, batch_id: u64) -> Option<Vec<u8>> {
        self.in_flight_deletes_map
            .lock()
            .await
            .get(&batch_id)
            .cloned()
    }

    /// Remove the in-flight delete record for `batch_id` if it still maps to `durable_key`.
    pub async fn complete_delete_in_flight(&self, batch_id: u64, durable_key: &[u8]) {
        complete_in_flight_entry(&self.in_flight_deletes_map, batch_id, durable_key).await;
    }

    /// Remove the in-flight record for a delete and return its durable key.
    pub async fn ack_delete_in_flight(&self, batch_id: u64) -> Option<Vec<u8>> {
        self.in_flight_deletes_map.lock().await.remove(&batch_id)
    }

    /// Clear all in-flight records on reconnect so entries are re-drained.
    pub async fn clear_in_flight(&self) {
        self.in_flight_inserts.lock().await.clear();
        self.in_flight_deletes_map.lock().await.clear();
    }
}
