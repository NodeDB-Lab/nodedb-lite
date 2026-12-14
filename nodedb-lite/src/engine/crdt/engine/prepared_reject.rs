// SPDX-License-Identifier: BUSL-1.1

//! Stage the rollback of a local delta Origin rejected in a private fork.

use nodedb_mem::ScopedMemory;

use crate::error::LiteError;

use super::prepared::{PreparedBacking, PreparedCrdtUnit};
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Fork the collection of pending delta `mutation_id` and roll its row
    /// back in the fork to the state before the delta.
    ///
    /// The restored state is the row at the version before the delta: the
    /// delta's own peers stop at its start, and every other peer keeps all
    /// its operations. A row absent there is deleted. Later local writes of
    /// the same row roll back with it, because they follow it causally. The live document and the pending queue stay
    /// unchanged until the unit publishes after its durable commit. Returns
    /// `None` when no pending delta has the id.
    pub fn prepare_reject_rollback(
        &mut self,
        mutation_id: u64,
        memory: ScopedMemory,
    ) -> Result<Option<PreparedCrdtUnit>, LiteError> {
        let Some(delta) = self
            .pending_deltas
            .iter()
            .find(|delta| delta.mutation_id == mutation_id)
        else {
            return Ok(None);
        };
        let collection = delta.collection.clone();
        let document_id = delta.document_id.clone();
        if delta.interval_only {
            // The delta carries no operation, so the row body stays. The
            // caller restores the row's prior interval from history.
            let mut unit = self.prepare_unit(&collection, &[], false, memory)?;
            unit.track_row(document_id)?;
            return Ok(Some(unit));
        }
        let start = loro::LoroDoc::decode_import_blob_meta(&delta.delta_bytes, true)
            .map_err(|error| {
                LiteError::crdt(
                    &format!("rejected delta {mutation_id} start version for '{collection}'"),
                    nodedb_crdt::CrdtError::ImportMalformed {
                        detail: error.to_string(),
                    },
                )
            })?
            .partial_start_vv;
        let mut unit = self.prepare_unit(&collection, &[], false, memory)?;
        unit.valid = false;
        let PreparedBacking::Crdt { state, .. } = &unit.backing else {
            return Err(super::cell::history_unavailable_error("RejectRollback"));
        };
        // The delta's blob names only the peers it carries. Every other peer
        // keeps its whole history, so accepted remote changes stay.
        let mut before = state.oplog_version_vector();
        for (peer, counter) in start.iter() {
            before.set_end(loro::ID::new(*peer, *counter));
        }
        let prior = state
            .read_at_version(&collection, &document_id, &before)
            .map_err(|error| LiteError::crdt("rejected delta prior row", error))?;
        match prior {
            Some(_) => {
                state
                    .restore_to_version(&collection, &document_id, &before)
                    .map_err(|error| LiteError::crdt("rejected delta rollback", error))?;
            }
            None => {
                state
                    .delete(&collection, &document_id)
                    .map_err(|error| LiteError::crdt("rejected delta rollback", error))?;
            }
        }
        unit.track_row(document_id)?;
        unit.valid = true;
        Ok(Some(unit))
    }
}
