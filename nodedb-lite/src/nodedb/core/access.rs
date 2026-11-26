// SPDX-License-Identifier: Apache-2.0

//! The write authority of an open database.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::error::LiteError;
use crate::storage::access::StoreAccess;
use crate::storage::engine::StorageEngine;

use super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// The write authority of this database.
    ///
    /// [`StoreAccess::ReadOnly`] means the open wrote nothing and every
    /// write returns [`LiteError::ReadOnly`].
    pub fn access(&self) -> StoreAccess {
        if self.fts_state.commits.is_read_only() {
            StoreAccess::ReadOnly
        } else {
            StoreAccess::ReadWrite
        }
    }

    /// Refuse `operation` on a read-only database before it changes memory
    /// or storage. For write paths that change in-memory state without the
    /// text mutation admission or a source commit.
    pub(crate) fn require_writable(&self, operation: &str) -> NodeDbResult<()> {
        if self.fts_state.commits.is_read_only() {
            return Err(NodeDbError::from(LiteError::ReadOnly {
                operation: operation.to_string(),
            }));
        }
        Ok(())
    }
}
