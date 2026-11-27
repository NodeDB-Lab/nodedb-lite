// SPDX-License-Identifier: Apache-2.0

//! Reads of the live R-trees that a prepared spatial unit checks against.

use nodedb_mem::ScopedMemory;
use nodedb_types::geometry::Srid;

use crate::error::LiteError;

use super::index::SpatialIndexManager;

impl SpatialIndexManager {
    /// The SRID the tree of `collection.field` holds. `None` when no tree
    /// exists or the tree holds no live and no ended entry, so its next
    /// entry decides.
    pub(crate) fn bound_srid(&self, collection: &str, field: &str) -> Option<Srid> {
        self.indices
            .get(&(collection.to_string(), field.to_string()))
            .filter(|tree| !tree.holds_nothing())
            .map(|tree| tree.srid())
    }

    /// Refuse `count` new entries when the entry ID space cannot hold them.
    pub(crate) fn check_entry_room(&self, count: u64) -> Result<(), LiteError> {
        match self.next_id.checked_add(count) {
            Some(_) => Ok(()),
            None => Err(LiteError::ProgramLimitExceeded {
                detail: "Spatial entry ID space is exhausted. Create a new spatial index"
                    .to_owned(),
            }),
        }
    }

    /// Whether `doc_id` has a live entry in the tree of `collection.field`.
    pub(crate) fn has_document(&self, collection: &str, field: &str, doc_id: &str) -> bool {
        self.doc_to_entry.contains_key(&(
            collection.to_string(),
            field.to_string(),
            doc_id.to_string(),
        ))
    }

    /// Whether `collection` has a tree, live or holding ended entries only.
    pub(crate) fn has_collection(&self, collection: &str) -> bool {
        self.indices.keys().any(|(owner, _)| owner == collection)
    }

    /// The memory handle every tree of this manager charges.
    pub(crate) fn memory(&self) -> &ScopedMemory {
        &self.memory
    }

    /// Drop every tree, document binding and entry counter, as a manager
    /// built by [`Self::new`] holds.
    pub(crate) fn clear_all(&mut self) {
        *self = Self::new(self.memory.clone());
    }
}
