// SPDX-License-Identifier: BUSL-1.1

//! Stage a remote Loro update in a private collection fork.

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
        let mut unit = self.prepare_unit(collection, &[], false, memory)?;
        unit.reserve(data.len().saturating_add(512))?;
        unit.valid = false;
        let tracked = unit.state.import_tracked(collection, data);
        let admission = tracked.outcome.map_err(|error| {
            LiteError::crdt(&format!("remote delta import for '{collection}'"), error)
        })?;
        warn_if_fully_trimmed(collection, "remote delta", &admission);
        for id in tracked.changed_rows {
            unit.track_row(id)?;
        }
        unit.valid = true;
        Ok(unit)
    }
}
