// SPDX-License-Identifier: Apache-2.0

//! Reads of the live R-trees that a prepared spatial unit checks against.

use nodedb_crs::CrsContext;
use nodedb_mem::ScopedMemory;
use nodedb_spatial::rtree::{RTree, RTreeEntry, TreeSrid};
use nodedb_types::geometry::{Srid, SridGeometry};
use nodedb_types::{BoundingBox, geometry_bbox_in};

use crate::error::LiteError;

use super::index::{SpatialIndexManager, mixed_srid};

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

    /// Replace the tree of `collection.field` with one bulk-loaded from
    /// `documents`. EMPTY geometries index nothing.
    ///
    /// Fails with `DataException` for an SRID `crs` does not define, and
    /// with `MixedSrid` when two geometries differ in SRID. A refused call
    /// changes no index.
    pub fn rebuild_from_documents(
        &mut self,
        collection: &str,
        field: &str,
        documents: &[(String, SridGeometry)],
        crs: &CrsContext<'_>,
    ) -> Result<(), LiteError> {
        let mut tree_srid: Option<TreeSrid> = None;
        let mut boxes: Vec<(&str, BoundingBox)> = Vec::with_capacity(documents.len());
        for (doc_id, geom) in documents {
            let resolved = TreeSrid::resolve(geom.srid, crs)?;
            if geom.is_empty() {
                continue;
            }
            match tree_srid {
                Some(fixed) if fixed.srid != resolved.srid => {
                    return Err(mixed_srid(collection, field, fixed.srid, resolved.srid));
                }
                Some(_) => {}
                None => tree_srid = Some(resolved),
            }
            boxes.push((
                doc_id.as_str(),
                geometry_bbox_in(geom.geometry(), resolved.space),
            ));
        }

        let count = u64::try_from(boxes.len()).map_err(|_| LiteError::ProgramLimitExceeded {
            detail: "Spatial rebuild has more entries than u64 can address. Reduce its input"
                .to_owned(),
        })?;
        let next_id =
            self.next_id
                .checked_add(count)
                .ok_or_else(|| LiteError::ProgramLimitExceeded {
                    detail: "Spatial entry ID space is exhausted. Create a new spatial index"
                        .to_owned(),
                })?;
        self.doc_to_entry.retain(|(coll, fld, _), entry_id| {
            let replaced = coll == collection && fld == field;
            if replaced {
                self.entry_to_doc.remove(entry_id);
            }
            !replaced
        });
        let mut entries = Vec::with_capacity(boxes.len());
        for (doc_id, bbox) in boxes {
            let id = self.next_id;
            self.next_id += 1;
            self.doc_to_entry.insert(
                (
                    collection.to_string(),
                    field.to_string(),
                    doc_id.to_string(),
                ),
                id,
            );
            self.entry_to_doc
                .insert(id, (collection.to_string(), doc_id.to_string()));
            entries.push(RTreeEntry { id, bbox });
        }

        self.next_id = next_id;
        let key = (collection.to_string(), field.to_string());
        let is_new = !self.indices.contains_key(&key);
        let tree = RTree::bulk_load(entries, self.memory.clone(), tree_srid.unwrap_or_default());
        self.indices.insert(key.clone(), tree);
        self.mark_tree_dirty(key, is_new, true);
        Ok(())
    }
}
