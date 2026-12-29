// SPDX-License-Identifier: Apache-2.0

//! Spatial outbound entries prepared inside a source batch, in one order.
//!
//! A spatial write commits its outbound entries in its own batch, so an
//! entry exists exactly when its write is durable. Inserts and deletes keep
//! separate queues but share one ID order, as the vector queues do: an
//! allocation takes the insert lease, then the delete lease, and numbers its
//! entries above both high waters in step order. A drain merges both queues
//! by ID, so Origin receives the changes in commit order.

use super::{PendingSpatialDelete, PendingSpatialInsert, SpatialOutbound};
#[cfg(feature = "spatial")]
use crate::engine::spatial::prepared::SpatialStep;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use crate::sync::outbound::durable_queue::{PendingPayload, PreparedQueueBatch};

/// One pending spatial change, in the shared insert and delete order.
#[derive(Debug, Clone)]
pub enum PendingSpatialOperation {
    Insert {
        key: Vec<u8>,
        entry: PendingSpatialInsert,
    },
    Delete {
        key: Vec<u8>,
        entry: PendingSpatialDelete,
    },
}

impl PendingSpatialOperation {
    /// The ID that orders this change against every other spatial change.
    pub fn batch_id(&self) -> u64 {
        match self {
            Self::Insert { entry, .. } => entry.batch_id,
            Self::Delete { entry, .. } => entry.batch_id,
        }
    }
}

impl<S: StorageEngine> SpatialOutbound<S> {
    /// The durable outbound entries of `steps`, prepared for one source
    /// batch in step order. A queue with no entry prepares nothing.
    ///
    /// Fails with `Backpressure` when a queue is at its cap, and with
    /// `Serialization` for a geometry that does not encode. A refusal
    /// prepares nothing.
    #[cfg(feature = "spatial")]
    pub(crate) async fn prepare_steps(
        &self,
        steps: &[SpatialStep],
    ) -> Result<Vec<PreparedQueueBatch<S>>, LiteError> {
        let mut entries = Vec::with_capacity(steps.len());
        for step in steps {
            entries.push(match &step.geometry {
                Some(geometry) => {
                    let geometry_bytes = zerompk::to_msgpack_vec(geometry).map_err(|error| {
                        LiteError::Serialization {
                            detail: format!(
                                "spatial outbound geometry of {:?}.{:?} for {:?}: {error}",
                                step.collection, step.field, step.doc_id
                            ),
                        }
                    })?;
                    PendingSpatialOperation::Insert {
                        key: Vec::new(),
                        entry: PendingSpatialInsert {
                            batch_id: 0,
                            collection: step.collection.clone(),
                            field: step.field.clone(),
                            doc_id: step.doc_id.clone(),
                            geometry_bytes,
                            seq: 0,
                        },
                    }
                }
                None => PendingSpatialOperation::Delete {
                    key: Vec::new(),
                    entry: PendingSpatialDelete {
                        batch_id: 0,
                        collection: step.collection.clone(),
                        field: step.field.clone(),
                        doc_id: step.doc_id.clone(),
                        seq: 0,
                    },
                },
            });
        }
        self.prepare_ordered(entries).await
    }

    /// Number `entries` in order above both queues' high waters and prepare
    /// them: the insert batch first, then the delete batch.
    pub(super) async fn prepare_ordered(
        &self,
        entries: Vec<PendingSpatialOperation>,
    ) -> Result<Vec<PreparedQueueBatch<S>>, LiteError> {
        let insert_lease = self.durable_inserts.lease().await?;
        let delete_lease = self.durable_deletes.lease().await?;
        let mut next = self
            .durable_inserts
            .high_water()
            .max(self.durable_deletes.high_water());
        let mut inserts = (Vec::new(), Vec::new());
        let mut deletes = (Vec::new(), Vec::new());
        for entry in entries {
            next = next.checked_add(1).ok_or_else(|| LiteError::Backpressure {
                detail:
                    "spatial outbound ID counter exhausted: create a new database before writing"
                        .into(),
            })?;
            match entry {
                PendingSpatialOperation::Insert { mut entry, .. } => {
                    entry.batch_id = next;
                    inserts.0.push(next);
                    inserts.1.push(entry);
                }
                PendingSpatialOperation::Delete { mut entry, .. } => {
                    entry.batch_id = next;
                    deletes.0.push(next);
                    deletes.1.push(entry);
                }
            }
        }
        let mut batches = Vec::new();
        if !inserts.0.is_empty() {
            batches.push(
                self.durable_inserts
                    .prepare_leased(insert_lease, &inserts.0, |_| encode(&inserts.1))?,
            );
        }
        if !deletes.0.is_empty() {
            batches.push(
                self.durable_deletes
                    .prepare_leased(delete_lease, &deletes.0, |_| encode(&deletes.1))?,
            );
        }
        Ok(batches)
    }
}

/// Each of `entries`, encoded. Their batch ids are assigned.
fn encode<P: PendingPayload>(entries: &[P]) -> Result<Vec<Vec<u8>>, LiteError> {
    entries.iter().map(PendingPayload::encode).collect()
}

/// Merge pending `inserts` and `deletes` into their one ID order and keep
/// the first `limit`. Each list holds the lowest IDs of its queue, so the
/// kept changes are a gapless prefix of the shared order.
pub fn merge_operations(
    inserts: Vec<(Vec<u8>, PendingSpatialInsert)>,
    deletes: Vec<(Vec<u8>, PendingSpatialDelete)>,
    limit: usize,
) -> Vec<PendingSpatialOperation> {
    let mut operations: Vec<PendingSpatialOperation> = inserts
        .into_iter()
        .map(|(key, entry)| PendingSpatialOperation::Insert { key, entry })
        .chain(
            deletes
                .into_iter()
                .map(|(key, entry)| PendingSpatialOperation::Delete { key, entry }),
        )
        .collect();
    operations.sort_by_key(PendingSpatialOperation::batch_id);
    operations.truncate(limit);
    operations
}
