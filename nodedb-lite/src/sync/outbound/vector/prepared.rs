// SPDX-License-Identifier: Apache-2.0

//! Source batches retain vector admission until their shared receipt resolves.

use nodedb_types::Namespace;
use tokio::sync::{OwnedMutexGuard, watch};

use super::{
    PendingVectorOperation, VectorOutbound,
    recovery::{HIGH_WATER_KEY, advance},
    state::Admission,
    types::invalid,
};
use crate::{
    error::LiteError,
    storage::engine::{StorageEngine, WriteOp},
};

/// Ordered vector writes owned by the enclosing source receipt.
#[must_use]
pub struct PreparedVectorBatch {
    admission: OwnedMutexGuard<Admission>,
    source_fence: watch::Sender<Option<String>>,
    writes: Vec<WriteOp>,
    next_batch: u64,
    next_insert: u64,
    next_delete: u64,
    next_counts: [u64; 2],
    high_water: Option<Vec<u8>>,
    armed: bool,
}

impl<S: StorageEngine> VectorOutbound<S> {
    /// Prepare only operations approved from the exact source row images.
    /// The caller retains source stamps and applies SyncGate before this call.
    /// Pending IDs and sequences must remain unset until admission assigns them.
    pub async fn prepare_entries(
        &self,
        operations: Vec<PendingVectorOperation>,
    ) -> Result<PreparedVectorBatch, LiteError> {
        self.prepare_with(operations, None)
            .await
            .map(|(batch, _)| batch)
    }

    /// [`Self::prepare_entries`] for the purge of document `id` of `collection`.
    ///
    /// The batch also removes each pending insert of the document that never
    /// left the device: it has no stream sequence and no send in flight.
    /// Origin holds no entry that depends on it. A sent insert stays until
    /// its acknowledgement retires it. Returns the inserts removed.
    pub(crate) async fn prepare_purge(
        &self,
        collection: &str,
        id: &str,
        operations: Vec<PendingVectorOperation>,
    ) -> Result<(PreparedVectorBatch, u64), LiteError> {
        self.prepare_with(operations, Some((collection, id))).await
    }

    async fn prepare_with(
        &self,
        operations: Vec<PendingVectorOperation>,
        purge: Option<(&str, &str)>,
    ) -> Result<(PreparedVectorBatch, u64), LiteError> {
        self.check_open()?;
        let mut admission = self.enter_admission().await?;
        self.check_open()?;
        admission.check()?;
        let removed = match purge {
            Some((collection, id)) => self.unsent_inserts(collection, id).await?,
            None => Vec::new(),
        };
        let removed_count =
            u64::try_from(removed.len()).map_err(|_| invalid("purged insert count exceeds u64"))?;
        let mut extra = [0u64; 2];
        for operation in &operations {
            if operation.batch_id() != 0
                || operation.seq() != 0
                || !operation.durable_key().is_empty()
            {
                return Err(LiteError::BadRequest {
                    detail: "prepared vector operation already has queue identity. Supply an unstamped source operation".into(),
                });
            }
            let kind = usize::from(matches!(operation, PendingVectorOperation::Delete { .. }));
            extra[kind] = extra[kind]
                .checked_add(1)
                .ok_or_else(|| invalid("prepared operation count exceeds u64"))?;
        }
        let mut next_counts = [
            self.current_count(&mut admission, Namespace::VectorInsertPending)
                .await?,
            self.current_count(&mut admission, Namespace::VectorDeletePending)
                .await?,
        ];
        next_counts[0] = next_counts[0]
            .checked_sub(removed_count)
            .ok_or_else(|| invalid("pending insert count is below the inserts a purge removes"))?;
        for kind in 0..2 {
            let current = next_counts[kind];
            next_counts[kind] = current
                .checked_add(extra[kind])
                .ok_or_else(|| invalid("pending count exceeds u64"))?;
            if next_counts[kind] > self.cap as u64 {
                return Err(LiteError::Backpressure {
                    detail: format!(
                        "vector outbound kind {kind} holds {current} pending entries with capacity {}. Sync before adding {} entries",
                        self.cap, extra[kind]
                    ),
                });
            }
        }
        let count = extra[0]
            .checked_add(extra[1])
            .ok_or_else(|| invalid("prepared operation count exceeds u64"))?;
        let next_batch = checked_advance(admission.next_batch, count)?;
        let next_insert = checked_advance(admission.next_insert, extra[0])?;
        let next_delete = checked_advance(admission.next_delete, extra[1])?;
        let mut batch = admission.next_batch;
        let mut keys = [admission.next_insert, admission.next_delete];
        let mut writes = Vec::with_capacity(
            operations
                .len()
                .saturating_add(removed.len())
                .saturating_add(1),
        );
        writes.extend(removed.into_iter().map(|key| WriteOp::Delete {
            ns: Namespace::VectorInsertPending,
            key,
        }));
        for mut operation in operations {
            let kind = usize::from(matches!(operation, PendingVectorOperation::Delete { .. }));
            let key = keys[kind].to_be_bytes().to_vec();
            match &mut operation {
                PendingVectorOperation::Insert { entry, .. } => {
                    entry.batch_id = batch;
                }
                PendingVectorOperation::Delete { entry, .. } => {
                    entry.batch_id = batch;
                }
            }
            writes.push(WriteOp::Put {
                ns: operation.namespace(),
                key,
                value: operation.encode()?,
            });
            batch = advance(batch)?;
            keys[kind] = advance(keys[kind])?;
        }
        let high_water = if count == 0 {
            admission.high_water.clone()
        } else {
            let high_water = (next_batch - 1).to_be_bytes().to_vec();
            writes.push(WriteOp::Put {
                ns: Namespace::Meta,
                key: HIGH_WATER_KEY.to_vec(),
                value: high_water.clone(),
            });
            Some(high_water)
        };
        let batch = PreparedVectorBatch {
            admission,
            source_fence: self.source_fence.clone(),
            writes,
            next_batch,
            next_insert,
            next_delete,
            next_counts,
            high_water,
            armed: false,
        };
        Ok((batch, removed_count))
    }

    /// The durable keys of the pending inserts of document `id` of
    /// `collection` that never left the device. Call under admission.
    async fn unsent_inserts(&self, collection: &str, id: &str) -> Result<Vec<Vec<u8>>, LiteError> {
        let in_flight: Vec<Vec<u8>> = self
            .in_flight_inserts
            .lock()
            .await
            .values()
            .cloned()
            .collect();
        let mut keys = Vec::new();
        for (key, payload) in self
            .storage
            .scan_prefix(Namespace::VectorInsertPending, b"")
            .await?
        {
            let operation =
                PendingVectorOperation::decode(Namespace::VectorInsertPending, key, &payload)?;
            let PendingVectorOperation::Insert { key, entry } = operation else {
                continue;
            };
            if entry.collection == collection
                && entry.id == id
                && entry.seq == 0
                && !in_flight.contains(&key)
            {
                keys.push(key);
            }
        }
        Ok(keys)
    }
}

fn checked_advance(value: u64, count: u64) -> Result<u64, LiteError> {
    value
        .checked_add(count)
        .ok_or_else(|| LiteError::Backpressure {
            detail:
                "vector outbound counter exhausted. Restore a valid counter backup before writing"
                    .into(),
        })
}

impl PreparedVectorBatch {
    /// Move serialized pending writes into the source batch before storage begins.
    pub fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    /// Arm the participant before the enclosing source storage await.
    pub fn before_io(&mut self) {
        self.armed = true;
    }

    /// Publish cached counters while the original admission lease remains held.
    pub fn publish(mut self) {
        self.admission.next_batch = self.next_batch;
        self.admission.next_insert = self.next_insert;
        self.admission.next_delete = self.next_delete;
        self.admission.insert_count.value = self.next_counts[0];
        self.admission.insert_count.dirty = false;
        self.admission.delete_count.value = self.next_counts[1];
        self.admission.delete_count.dirty = false;
        self.admission.sync_full();
        self.admission.high_water = self.high_water.take();
        self.armed = false;
    }

    /// Release an absent batch without consuming counters or capacity.
    pub fn abort(mut self) {
        self.armed = false;
    }

    /// Retain admission until the source owner closes its unresolved receipt.
    pub fn fence_unknown(&mut self) {
        self.armed = true;
        self.admission.fence = Some(UNRESOLVED.into());
        self.source_fence.send_replace(Some(UNRESOLVED.into()));
    }

    /// Release closed unresolved ownership without publishing cached counters.
    pub fn abandon(mut self) {
        self.admission.fence = Some(UNRESOLVED.into());
        self.source_fence.send_replace(Some(UNRESOLVED.into()));
        self.armed = false;
    }
}

impl Drop for PreparedVectorBatch {
    fn drop(&mut self) {
        if self.armed {
            self.admission.fence = Some(UNRESOLVED.into());
            self.source_fence.send_replace(Some(UNRESOLVED.into()));
        }
    }
}

const UNRESOLVED: &str = "vector source storage outcome is unresolved. Close and reopen before writing or syncing vectors";
