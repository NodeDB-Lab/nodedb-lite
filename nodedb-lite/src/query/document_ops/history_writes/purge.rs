// SPDX-License-Identifier: Apache-2.0
//! Stage the purge of one document, and commit a candidate with no derived change.

use crate::engine::crdt::CrdtEngine;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::source_commit::OwnedSourceCommit;
use super::HistoryWrite;

impl HistoryWrite {
    /// Stage the purge of document `id` of `collection` in a fresh candidate.
    ///
    /// [`CrdtEngine::purge_document`] decides what the candidate removes.
    /// `sync` is the sync gate's decision for the document. A collection
    /// with no CRDT state, such as an empty one, stages nothing. Returns
    /// whether the live document existed.
    pub(crate) fn stage_purge(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        id: &str,
        sync: bool,
    ) -> Result<bool, LiteError> {
        if self
            .units
            .iter()
            .any(|unit| unit.collection() == collection)
        {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "a purge in '{collection}' needs a fresh candidate. Record the staged write first"
                ),
            });
        }
        if crdt.state(collection).is_none() {
            return Ok(false);
        }
        let existed = crdt.exists(collection, id);
        let unit = crdt.purge_document(collection, id, sync, self.memory.clone())?;
        self.units.push(unit);
        Ok(existed)
    }

    /// The owned commit of the candidate staged in `collection`: a purge or
    /// a clear.
    ///
    /// The commit holds the CRDT candidate and this write's guards. It holds
    /// no history version and no derived change: the caller adds the
    /// removals. A collection with no staged candidate commits no CRDT change.
    pub(crate) fn prepare_without_derived<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
    ) -> Result<OwnedSourceCommit<S>, LiteError> {
        let units = match self
            .units
            .iter()
            .position(|unit| unit.collection() == collection)
        {
            Some(position) => {
                let unit = self.units.remove(position);
                vec![
                    engine
                        .crdt
                        .lock_or_recover()
                        .plan_prepared_persistence(unit)?,
                ]
            }
            None => Vec::new(),
        };
        let prerequisite_memory = units.is_empty().then(|| self.memory.clone());
        let guards = self
            .build
            .take()
            .into_iter()
            .chain(self.ddl.take())
            .collect();
        Ok(OwnedSourceCommit {
            publication: Some(()),
            retained_guards: Vec::new(),
            #[cfg(not(target_arch = "wasm32"))]
            native_queues: Vec::new(),
            storage: engine.storage.clone(),
            crdt: engine.crdt.clone(),
            fts: engine.fts_state.clone(),
            indexes: engine.indexes.clone(),
            sparse: engine.sparse_state.clone(),
            units,
            prerequisite_memory,
            derived: Vec::new(),
            writes: Vec::new(),
            permit: self.permit.clone(),
            guards,
            finalizer: None,
        })
    }
}
