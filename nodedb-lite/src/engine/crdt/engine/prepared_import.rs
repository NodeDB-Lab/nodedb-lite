// SPDX-License-Identifier: BUSL-1.1

//! Stage a Loro update in a private collection fork.

use nodedb_crdt::{CrdtState, TrackedImport};
use nodedb_mem::ScopedMemory;

use crate::error::LiteError;

use super::lifecycle::warn_if_fully_trimmed;
use super::prepared::PreparedCrdtUnit;
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Fork `collection` and import the remote update `data` into the fork.
    ///
    /// The live document stays unchanged until the unit publishes after its
    /// durable commit. A failed import drops the fork, so it leaves no trace.
    /// The unit queues nothing for Origin. Its touched rows are the rows an
    /// applied operation of the update wrote, so a re-delivered update
    /// touches none.
    pub fn prepare_remote_import(
        &mut self,
        collection: &str,
        data: &[u8],
        memory: ScopedMemory,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        self.prepare_import(collection, data, memory, ImportKind::Remote)
    }

    /// Fork `collection` and import update `data`, which this device wrote
    /// itself, into the fork. A re-issued RESTORE snapshot comes here.
    ///
    /// Admitted as local, like [`Self::import_local_tracked`]. The live
    /// document stays unchanged until the unit publishes after its durable
    /// commit. A failed import drops the fork, so it leaves no trace. The
    /// update is this device's own state, so the unit queues nothing for
    /// Origin, with sync on or off. In local-only mode the commit stores
    /// each touched row. The touched rows are the rows an applied operation
    /// of the update wrote.
    pub fn prepare_local_import(
        &mut self,
        collection: &str,
        data: &[u8],
        memory: ScopedMemory,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        self.prepare_import(collection, data, memory, ImportKind::Local)
    }

    fn prepare_import(
        &mut self,
        collection: &str,
        data: &[u8],
        memory: ScopedMemory,
        kind: ImportKind,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        let mut unit = self.prepare_unit(collection, &[], false, memory)?;
        let sync_bytes = if matches!(kind, ImportKind::Remote) && !self.local_only {
            self.sync_states
                .get(collection)
                .map_or(0, |cell| cell.estimated_memory_bytes())
        } else {
            0
        };
        unit.reserve(
            data.len()
                .saturating_mul(2)
                .saturating_add(sync_bytes)
                .saturating_add(512),
        )?;
        unit.valid = false;
        if matches!(kind, ImportKind::Remote) && !self.local_only {
            let sync_state = match self.sync_states.get(collection) {
                Some(cell) => cell
                    .fork_for_write()
                    .map_err(|error| LiteError::crdt("native sync remote fork", error))?,
                None => CrdtState::new(Self::collection_peer_id(self.peer_id, collection))
                    .map_err(|error| LiteError::crdt("native sync remote fork", error))?,
            };
            let sync_tracked = kind.import(&sync_state, collection, data);
            let _ = sync_tracked.outcome.map_err(|error| {
                LiteError::crdt(&format!("{} import for '{collection}'", kind.name()), error)
            })?;
            unit.sync_state = Some(sync_state);
        }
        let tracked = kind.import(&unit.state, collection, data);
        let admission = tracked.outcome.map_err(|error| {
            LiteError::crdt(&format!("{} import for '{collection}'", kind.name()), error)
        })?;
        warn_if_fully_trimmed(collection, kind.name(), &admission);
        for id in tracked.changed_rows {
            unit.track_row(id)?;
        }
        unit.valid = true;
        Ok(unit)
    }
}

/// Who wrote an imported update, which sets its admission.
#[derive(Clone, Copy)]
enum ImportKind {
    /// A peer or Origin. The size ceilings of an untrusted update apply.
    Remote,
    /// This device.
    Local,
}

impl ImportKind {
    fn import(self, state: &CrdtState, collection: &str, data: &[u8]) -> TrackedImport {
        match self {
            Self::Remote => state.import_tracked(collection, data),
            Self::Local => state.import_local_tracked(collection, data),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Remote => "remote delta",
            Self::Local => "update",
        }
    }
}
