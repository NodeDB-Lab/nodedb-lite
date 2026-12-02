// SPDX-License-Identifier: Apache-2.0

//! One durable window spans index/delete order and unpublished barriers.

use super::{FtsOutbound, PendingFtsDelete, PendingFtsIndex, PendingFtsOperation, types::invalid};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};
use nodedb_types::Namespace;
use std::sync::Arc;

impl<S: StorageEngine> FtsOutbound<S> {
    pub async fn drain_operations(
        &self,
        limit: usize,
    ) -> Result<Vec<PendingFtsOperation>, LiteError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.shared.state.lock_or_recover().check()?;
        if let Ok(lease) = Arc::clone(&self.shared.io).try_lock_owned() {
            self.refresh_dirty().await?;
            self.spill_with_lease(lease).await?;
        }
        let (admission_ceiling, initial_barrier) = {
            let state = self.shared.state.lock_or_recover();
            state.check()?;
            (state.next_batch, state.barrier())
        };
        let mut operations = self.read_kind(Namespace::FtsIndexPending, limit).await?;
        operations.extend(self.read_kind(Namespace::FtsDeletePending, limit).await?);
        operations.sort_unstable_by_key(PendingFtsOperation::batch_id);
        if operations
            .windows(2)
            .any(|pair| pair[0].batch_id() == pair[1].batch_id())
        {
            return Err(invalid("duplicate batch ID across pending kinds"));
        }
        let state = self.shared.state.lock_or_recover();
        state.check()?;
        // Namespace scans can observe different commits. Exclude all later admissions.
        let ceiling = initial_barrier
            .into_iter()
            .chain(state.barrier())
            .fold(admission_ceiling, u64::min);
        operations.retain(|op| op.batch_id() < ceiling);
        operations.truncate(limit);
        operations.retain(|op| {
            !state
                .in_flight
                .get(&op.batch_id())
                .is_some_and(|(ns, key)| *ns == op.namespace() && key == op.durable_key())
        });
        Ok(operations)
    }
    async fn read_kind(
        &self,
        ns: Namespace,
        limit: usize,
    ) -> Result<Vec<PendingFtsOperation>, LiteError> {
        self.storage
            .scan_range(ns, &[], limit)
            .await?
            .into_iter()
            .map(|(key, payload)| PendingFtsOperation::decode(ns, key, &payload))
            .collect()
    }
    pub async fn mark_operation_in_flight(
        &self,
        operation: &PendingFtsOperation,
    ) -> Result<(), LiteError> {
        let mut state = self.shared.state.lock_or_recover();
        state.check()?;
        state.in_flight.insert(
            operation.batch_id(),
            (operation.namespace(), operation.durable_key().to_vec()),
        );
        Ok(())
    }
    pub async fn clear_in_flight(&self) {
        self.shared.state.lock_or_recover().in_flight.clear();
    }
    /// Drop every queued index and delete of `collection`, sent or not, and
    /// their in-flight records: Origin purged it, so none can apply. Staged
    /// operations spill first, so none of the collection's reaches Origin
    /// later. Returns the number dropped.
    pub async fn discard_collection(&self, collection: &str) -> Result<usize, LiteError> {
        let _lifecycle = self.admit_ack().await?;
        self.flush_staging().await?;
        let _lease = self.shared.io.lock().await;
        self.shared.state.lock_or_recover().check()?;
        let mut dropped = 0;
        for ns in [Namespace::FtsIndexPending, Namespace::FtsDeletePending] {
            let doomed: Vec<PendingFtsOperation> = self
                .read_kind(ns, usize::MAX)
                .await?
                .into_iter()
                .filter(|op| op.collection() == collection)
                .collect();
            if doomed.is_empty() {
                continue;
            }
            self.shared.state.lock_or_recover().dirty[super::state::index(ns)?] = true;
            let writes = doomed
                .iter()
                .map(|op| crate::storage::engine::WriteOp::Delete {
                    ns,
                    key: op.durable_key().to_vec(),
                })
                .collect::<Vec<_>>();
            self.storage.batch_write(&writes).await?;
            self.shared
                .state
                .lock_or_recover()
                .in_flight
                .retain(|_, (kind, key)| {
                    !(*kind == ns && doomed.iter().any(|op| op.durable_key() == key.as_slice()))
                });
            dropped += doomed.len();
        }
        self.refresh_dirty().await?;
        Ok(dropped)
    }
    pub async fn drain_indexes(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingFtsIndex)>, LiteError> {
        Ok(self
            .drain_operations(limit)
            .await?
            .into_iter()
            .filter_map(|op| match op {
                PendingFtsOperation::Index { key, entry } => Some((key, entry)),
                _ => None,
            })
            .collect())
    }
    pub async fn drain_deletes(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingFtsDelete)>, LiteError> {
        Ok(self
            .drain_operations(limit)
            .await?
            .into_iter()
            .filter_map(|op| match op {
                PendingFtsOperation::Delete { key, entry } => Some((key, entry)),
                _ => None,
            })
            .collect())
    }
    #[cfg(test)]
    pub async fn mark_index_in_flight(&self, batch_id: u64, key: Vec<u8>) {
        self.shared
            .state
            .lock_or_recover()
            .in_flight
            .insert(batch_id, (Namespace::FtsIndexPending, key));
    }
    #[cfg(test)]
    pub async fn mark_delete_in_flight(&self, batch_id: u64, key: Vec<u8>) {
        self.shared
            .state
            .lock_or_recover()
            .in_flight
            .insert(batch_id, (Namespace::FtsDeletePending, key));
    }
    #[cfg(test)]
    pub async fn ack_index_in_flight(&self, batch_id: u64) -> Option<Vec<u8>> {
        self.remove_in_flight(batch_id, Namespace::FtsIndexPending)
    }
    #[cfg(test)]
    pub async fn ack_delete_in_flight(&self, batch_id: u64) -> Option<Vec<u8>> {
        self.remove_in_flight(batch_id, Namespace::FtsDeletePending)
    }
    #[cfg(test)]
    fn remove_in_flight(&self, batch_id: u64, ns: Namespace) -> Option<Vec<u8>> {
        let mut state = self.shared.state.lock_or_recover();
        if state
            .in_flight
            .get(&batch_id)
            .is_some_and(|(kind, _)| *kind == ns)
        {
            state.in_flight.remove(&batch_id).map(|(_, key)| key)
        } else {
            None
        }
    }
    #[cfg(test)]
    pub async fn ack_index_keys(&self, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        self.ack_keys(Namespace::FtsIndexPending, keys).await
    }
    #[cfg(test)]
    pub async fn ack_delete_keys(&self, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        self.ack_keys(Namespace::FtsDeletePending, keys).await
    }
    #[cfg(test)]
    async fn ack_keys(&self, ns: Namespace, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        let _lease = self.shared.io.lock().await;
        self.shared.state.lock_or_recover().check()?;
        self.shared.state.lock_or_recover().dirty[super::state::index(ns)?] = true;
        let writes = keys
            .iter()
            .map(|key| crate::storage::engine::WriteOp::Delete {
                ns,
                key: key.clone(),
            })
            .collect::<Vec<_>>();
        self.storage.batch_write(&writes).await?;
        self.refresh_dirty().await
    }
    #[cfg(test)]
    pub async fn update_index_entry(
        &self,
        key: &[u8],
        entry: &PendingFtsIndex,
    ) -> Result<(), LiteError> {
        self.update(
            Namespace::FtsIndexPending,
            key,
            zerompk::to_msgpack_vec(entry),
        )
        .await
    }
    #[cfg(test)]
    pub async fn update_delete_entry(
        &self,
        key: &[u8],
        entry: &PendingFtsDelete,
    ) -> Result<(), LiteError> {
        self.update(
            Namespace::FtsDeletePending,
            key,
            zerompk::to_msgpack_vec(entry),
        )
        .await
    }
    #[cfg(test)]
    async fn update(
        &self,
        ns: Namespace,
        key: &[u8],
        payload: Result<Vec<u8>, zerompk::Error>,
    ) -> Result<(), LiteError> {
        let payload = payload.map_err(|error| LiteError::Serialization {
            detail: format!("FTS pending encode: {error}"),
        })?;
        let _lease = self.shared.io.lock().await;
        self.shared.state.lock_or_recover().check()?;
        self.storage.put(ns, key, &payload).await
    }
}
