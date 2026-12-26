// SPDX-License-Identifier: Apache-2.0

//! Private source contributions reserve admission without holding an IO lease.

use super::{
    FtsOutbound, PendingFtsDelete, PendingFtsIndex, PendingFtsOperation,
    state::{Shared, index},
};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};
use std::sync::Arc;

/// Reserved entries remain invisible until their enclosing source batch publishes.
#[must_use]
pub struct PreparedFtsEntries<S: StorageEngine> {
    pub(super) storage: Arc<S>,
    pub(super) shared: Arc<Shared>,
    pub(super) operations: Vec<PendingFtsOperation>,
    pub(super) released: bool,
}
impl<S: StorageEngine> PreparedFtsEntries<S> {
    pub(super) fn release(&mut self) {
        if self.released {
            return;
        }
        let mut state = self.shared.state.lock_or_recover();
        for operation in &self.operations {
            if state.private.remove(&operation.batch_id())
                && let Ok(kind) = index(operation.namespace())
            {
                state.volatile[kind] -= 1;
            }
        }
        self.shared.sync_full(&state);
        self.released = true;
        drop(state);
        self.shared.changed.notify_waiters();
    }
}
impl<S: StorageEngine> Drop for PreparedFtsEntries<S> {
    fn drop(&mut self) {
        self.release();
    }
}
impl<S: StorageEngine> FtsOutbound<S> {
    /// Capture payload and privacy decisions before source storage begins.
    pub async fn prepare_document_entries(
        &self,
        collection: &str,
        entries: &[(String, Vec<(String, String)>)],
    ) -> Result<PreparedFtsEntries<S>, LiteError> {
        let mut state = self.shared.state.lock_or_recover();
        state.check()?;
        let deletes = entries
            .iter()
            .filter(|(_, fields)| fields.is_empty())
            .count() as u64;
        state.room([entries.len() as u64 - deletes, deletes])?;
        // Counter exhaustion must precede the first reservation.
        state
            .next_batch
            .checked_add(entries.len() as u64)
            .ok_or_else(|| super::types::invalid("batch counter exhausted"))?;
        state
            .next_insert
            .checked_add(entries.len() as u64 - deletes)
            .ok_or_else(|| super::types::invalid("index key counter exhausted"))?;
        state
            .next_delete
            .checked_add(deletes)
            .ok_or_else(|| super::types::invalid("delete key counter exhausted"))?;
        let mut operations = Vec::with_capacity(entries.len());
        for (doc_id, fields) in entries {
            let operation = if fields.is_empty() {
                PendingFtsOperation::Delete {
                    key: Vec::new(),
                    entry: PendingFtsDelete {
                        batch_id: 0,
                        collection: collection.into(),
                        doc_id: doc_id.clone(),
                        seq: 0,
                    },
                }
            } else {
                PendingFtsOperation::Index {
                    key: Vec::new(),
                    entry: PendingFtsIndex {
                        batch_id: 0,
                        collection: collection.into(),
                        doc_id: doc_id.clone(),
                        fields: fields.clone(),
                        seq: 0,
                    },
                }
            };
            let operation = state.allocate(operation)?;
            state.volatile[index(operation.namespace())?] += 1;
            state.private.insert(operation.batch_id());
            operations.push(operation);
        }
        self.shared.sync_full(&state);
        Ok(PreparedFtsEntries {
            storage: Arc::clone(&self.storage),
            shared: Arc::clone(&self.shared),
            operations,
            released: false,
        })
    }
}
