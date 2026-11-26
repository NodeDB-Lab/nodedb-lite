//! Per-collection spatial index manager for Lite.
//!
//! Wraps `nodedb_spatial::RTree` with:
//! - Incremental insert/delete on document put/delete
//! - Geometry extraction from document fields
//! - Checkpoint/restore via MessagePack + CRC32C (same pattern as HNSW/CSR)
//! - Spatial query execution (range search, nearest neighbor)

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_mem::ScopedMemory;
use nodedb_spatial::rtree::{RTree, RTreeEntry, TreeSrid, UNVERSIONED};
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::geometry::{Srid, SridGeometry};
use nodedb_types::{BoundingBox, geometry_bbox_in};

use crate::error::LiteError;
use crate::runtime::next_system_ordinal;

/// `(collection, field, doc_id)` of one indexed geometry.
pub type DocKey = (String, String, String);

type CheckpointData = (Vec<(String, String, Vec<u8>)>, HashMap<DocKey, u64>, u64);

/// Manages per-collection R-tree spatial indexes.
///
/// Each geometry field of a collection gets its own R-tree. Every entry of
/// one tree is in one SRID: the first entry fixes it.
pub struct SpatialIndexManager {
    /// (collection_name, field_name) → R-tree.
    pub(super) indices: HashMap<(String, String), RTree>,
    /// `(collection, field, doc_id)` → entry ID in that field's R-tree.
    doc_to_entry: HashMap<DocKey, u64>,
    /// Inverse map: entry_id → (collection, doc_id) for scan result resolution.
    pub(super) entry_to_doc: HashMap<u64, (String, String)>,
    /// Next entry ID (monotonically increasing).
    next_id: u64,
    /// Governor handle bound to the spatial engine budget. Cloned into every
    /// R-tree this manager creates.
    memory: ScopedMemory,
}

impl SpatialIndexManager {
    pub fn new(memory: ScopedMemory) -> Self {
        Self {
            indices: HashMap::new(),
            doc_to_entry: HashMap::new(),
            entry_to_doc: HashMap::new(),
            next_id: 1,
            memory,
        }
    }

    /// Resolve an R-tree entry ID to its document ID within a collection.
    pub fn doc_id_for_entry(&self, entry_id: u64) -> Option<&str> {
        self.entry_to_doc
            .get(&entry_id)
            .map(|(_, doc_id)| doc_id.as_str())
    }

    /// Index a document's geometry in `field`, replacing the entry the
    /// document held there. An EMPTY geometry removes the entry and indexes
    /// nothing.
    ///
    /// The write stamps one system-time ordinal: the new entry is live from
    /// it, and the replaced entry ends at it. A read at an earlier cut still
    /// finds the replaced entry.
    ///
    /// Fails with `DataException` when `crs` does not define the SRID. Fails
    /// with `MixedSrid` when the field's tree holds another SRID. A refused
    /// call changes no index.
    pub fn index_document(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        geometry: &SridGeometry,
        crs: &CrsContext<'_>,
    ) -> Result<(), LiteError> {
        let ordinal = next_system_ordinal();
        self.index_at(collection, field, doc_id, geometry, crs, ordinal)
    }

    /// [`Self::index_document`] for a rebuild from stored rows: the entry is
    /// visible at every cut, and the replaced entry keeps no history.
    pub fn index_document_unversioned(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        geometry: &SridGeometry,
        crs: &CrsContext<'_>,
    ) -> Result<(), LiteError> {
        self.index_at(collection, field, doc_id, geometry, crs, UNVERSIONED)
    }

    fn index_at(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        geometry: &SridGeometry,
        crs: &CrsContext<'_>,
        ordinal: i64,
    ) -> Result<(), LiteError> {
        let tree_srid = TreeSrid::resolve(geometry.srid, crs)?;
        let key = (collection.to_string(), field.to_string());
        if geometry.is_empty() {
            self.end_document(collection, field, doc_id, ordinal);
            return Ok(());
        }
        if let Some(tree) = self.indices.get(&key)
            && !tree.accepts_srid(geometry.srid)
        {
            return Err(mixed_srid(collection, field, tree.srid(), geometry.srid));
        }
        let next_id =
            self.next_id
                .checked_add(1)
                .ok_or_else(|| LiteError::ProgramLimitExceeded {
                    detail: "Spatial entry ID space is exhausted. Create a new spatial index"
                        .to_owned(),
                })?;
        self.end_document(collection, field, doc_id, ordinal);

        let bbox = geometry_bbox_in(geometry.geometry(), tree_srid.space);
        let memory = self.memory.clone();
        let tree = self
            .indices
            .entry(key)
            .or_insert_with(|| RTree::new(memory, tree_srid));
        // The check above admitted this SRID. The removal can only empty the
        // tree, so binding cannot refuse here.
        tree.bind_srid(tree_srid)
            .map_err(|m| mixed_srid(collection, field, m.index, m.entry))?;
        let entry_id = self.next_id;
        self.next_id = next_id;
        tree.insert_at(RTreeEntry { id: entry_id, bbox }, ordinal);
        self.doc_to_entry.insert(
            (
                collection.to_string(),
                field.to_string(),
                doc_id.to_string(),
            ),
            entry_id,
        );
        self.entry_to_doc
            .insert(entry_id, (collection.to_string(), doc_id.to_string()));
        Ok(())
    }

    /// Remove a document's geometry from the index. The entry ends at this
    /// write's system-time ordinal, so a read at an earlier cut still finds
    /// it.
    pub fn remove_document(&mut self, collection: &str, field: &str, doc_id: &str) {
        self.end_document(collection, field, doc_id, next_system_ordinal());
    }

    /// The live and ended entries of `doc_id` in every tree of `collection`.
    pub fn document_entries(&self, collection: &str, doc_id: &str) -> usize {
        self.indices
            .iter()
            .filter(|((tree_collection, _), _)| tree_collection == collection)
            .map(|((_, field), tree)| {
                let doc_key = (collection.to_string(), field.clone(), doc_id.to_string());
                let live = usize::from(self.doc_to_entry.contains_key(&doc_key));
                let ended = tree
                    .history_rows()
                    .ended
                    .iter()
                    .filter(|entry| entry.document_id == doc_id)
                    .count();
                live + ended
            })
            .sum()
    }

    /// Erase every entry of `doc_id` in every tree of `collection`: the live
    /// entry with its start, and each ended entry. No cut reads the document
    /// afterwards. Returns the entries erased.
    pub fn purge_document(&mut self, collection: &str, doc_id: &str) -> usize {
        let mut erased = 0;
        for ((tree_collection, field), tree) in &mut self.indices {
            if tree_collection != collection {
                continue;
            }
            let doc_key = (tree_collection.clone(), field.clone(), doc_id.to_string());
            if let Some(entry_id) = self.doc_to_entry.remove(&doc_key) {
                self.entry_to_doc.remove(&entry_id);
                if tree.forget(entry_id) {
                    erased += 1;
                }
            }
            let rows = tree.history_rows();
            let ended = rows.ended.len();
            let kept: Vec<_> = rows
                .ended
                .into_iter()
                .filter(|entry| entry.document_id != doc_id)
                .collect();
            if kept.len() != ended {
                erased += ended - kept.len();
                tree.restore_history(nodedb_spatial::rtree::HistoryRows {
                    live: rows.live,
                    ended: kept,
                });
            }
        }
        erased
    }

    /// End the entry `doc_id` holds in `field` at ordinal `sys_to`.
    fn end_document(&mut self, collection: &str, field: &str, doc_id: &str, sys_to: i64) {
        let doc_key = (
            collection.to_string(),
            field.to_string(),
            doc_id.to_string(),
        );
        if let Some(entry_id) = self.doc_to_entry.remove(&doc_key) {
            self.entry_to_doc.remove(&entry_id);
            let key = (doc_key.0, doc_key.1);
            if let Some(tree) = self.indices.get_mut(&key) {
                tree.end_at(entry_id, doc_id, sys_to);
            }
        }
    }

    /// Refuse a geometry, written or queried, in an SRID other than the SRID
    /// of the tree of `collection.field`. No implicit transform runs. A
    /// field with no tree, or an empty tree, accepts any SRID.
    pub fn check_srid(&self, collection: &str, field: &str, srid: Srid) -> Result<(), LiteError> {
        let key = (collection.to_string(), field.to_string());
        match self.indices.get(&key) {
            Some(tree) if !tree.accepts_srid(srid) => {
                Err(mixed_srid(collection, field, tree.srid(), srid))
            }
            _ => Ok(()),
        }
    }

    /// Remove every entry of every R-tree `collection` owns. Each tree stays
    /// registered under its `(collection, field)` key, so the next checkpoint
    /// writes it out empty instead of leaving a stale blob behind. Returns
    /// the `(field, doc_id)` of every entry removed.
    pub fn truncate_collection(&mut self, collection: &str) -> Vec<(String, String)> {
        for ((coll, _), tree) in self.indices.iter_mut() {
            if coll == collection {
                *tree = RTree::new(self.memory.clone(), tree.tree_srid());
            }
        }
        let mut removed = Vec::new();
        self.doc_to_entry.retain(|(coll, field, doc_id), entry_id| {
            if coll != collection {
                return true;
            }
            self.entry_to_doc.remove(entry_id);
            removed.push((field.clone(), doc_id.clone()));
            false
        });
        removed
    }

    /// Range search: find all document entry IDs whose bbox intersects the query.
    pub fn search(&self, collection: &str, field: &str, query: &BoundingBox) -> Vec<&RTreeEntry> {
        let key = (collection.to_string(), field.to_string());
        match self.indices.get(&key) {
            Some(tree) => tree.search(query),
            None => Vec::new(),
        }
    }

    /// Nearest-neighbor search.
    pub fn nearest(
        &self,
        collection: &str,
        field: &str,
        lng: f64,
        lat: f64,
        k: usize,
    ) -> Vec<nodedb_spatial::rtree::NnResult> {
        let key = (collection.to_string(), field.to_string());
        match self.indices.get(&key) {
            Some(tree) => tree.nearest(lng, lat, k),
            None => Vec::new(),
        }
    }

    /// Number of indexed entries across all collections.
    /// Whether no spatial indices exist.
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    pub fn total_entries(&self) -> usize {
        self.indices.values().map(|t| t.len()).sum()
    }

    /// Number of indexed collections.
    pub fn collection_count(&self) -> usize {
        self.indices.len()
    }

    /// Checkpoint all R-trees to bytes for persistence.
    ///
    /// Returns a vec of `(collection, field, rtree_bytes)`.
    pub fn checkpoint_all(&self) -> NodeDbResult<Vec<(String, String, Vec<u8>)>> {
        self.indices
            .iter()
            .map(|((collection, field), tree)| {
                let bytes = tree.checkpoint_to_bytes(None).map_err(|error| {
                    NodeDbError::storage(format!(
                        "spatial checkpoint serialization for {collection:?}.{field:?}: {error}"
                    ))
                })?;
                Ok((collection.clone(), field.clone(), bytes))
            })
            .collect()
    }

    /// Capture every tree, document binding, and entry counter without omitting errors.
    pub fn checkpoint_data(&self) -> NodeDbResult<CheckpointData> {
        Ok((
            self.checkpoint_all()?,
            self.doc_to_entry.clone(),
            self.next_id,
        ))
    }

    /// Replace state only after every tree and document binding passes checks.
    pub fn load_checkpoint(
        &mut self,
        checkpoints: &[(String, String, Vec<u8>)],
        doc_to_entry: HashMap<DocKey, u64>,
        next_id: u64,
    ) -> NodeDbResult<()> {
        let mut indices = HashMap::with_capacity(checkpoints.len());
        for (collection, field, bytes) in checkpoints {
            let key = super::identity::tree_key(collection, field)?;
            let tree = RTree::from_checkpoint(bytes, None, self.memory.clone())
                .map_err(|error| super::identity::invalid(&key, error))?;
            if indices
                .insert((collection.clone(), field.clone()), tree)
                .is_some()
            {
                return Err(super::identity::invalid(&key, "duplicate index identity"));
            }
        }
        super::checkpoint::validate_mappings(&indices, &doc_to_entry, next_id)?;
        self.install_checkpoint(indices, doc_to_entry, next_id);
        Ok(())
    }

    pub(crate) fn from_restored(
        restored: super::checkpoint::RestoredSpatial,
        memory: ScopedMemory,
    ) -> Self {
        let mut manager = Self::new(memory);
        manager.install_checkpoint(restored.indices, restored.doc_to_entry, restored.next_id);
        manager
    }

    fn install_checkpoint(
        &mut self,
        indices: HashMap<(String, String), RTree>,
        doc_to_entry: HashMap<DocKey, u64>,
        next_id: u64,
    ) {
        self.entry_to_doc = doc_to_entry
            .iter()
            .map(|((collection, _, document), entry)| {
                (*entry, (collection.clone(), document.clone()))
            })
            .collect();
        self.indices = indices;
        self.doc_to_entry = doc_to_entry;
        self.next_id = next_id;
    }

    /// Restore R-trees from raw checkpoint bytes only (no doc_to_entry).
    ///
    /// Used as a fallback when no docmap is available (e.g. legacy checkpoints
    /// written before this field was introduced). After restoration, upserts
    /// and deletes of already-indexed docs may not evict stale entries; a full
    /// rebuild from documents is the reliable recovery path in that case.
    pub fn restore_all(checkpoints: &[(String, String, Vec<u8>)], memory: ScopedMemory) -> Self {
        let mut manager = Self::new(memory);
        for (collection, field, bytes) in checkpoints {
            match RTree::from_checkpoint(bytes, None, manager.memory.clone()) {
                Ok(tree) => {
                    let max_id = tree.entries().iter().map(|e| e.id).max().unwrap_or(0);
                    if max_id >= manager.next_id {
                        manager.next_id = max_id + 1;
                    }
                    manager
                        .indices
                        .insert((collection.clone(), field.clone()), tree);
                }
                Err(e) => {
                    tracing::warn!(
                        collection = %collection,
                        field = %field,
                        error = %e,
                        "spatial index restore failed, will rebuild from documents"
                    );
                }
            }
        }
        manager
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
        let tree = RTree::bulk_load(entries, self.memory.clone(), tree_srid.unwrap_or_default());
        self.indices
            .insert((collection.to_string(), field.to_string()), tree);
        Ok(())
    }
}

/// The `MixedSrid` refusal for a geometry in `entry` offered to the tree of
/// `collection.field`, which holds `index`.
fn mixed_srid(collection: &str, field: &str, index: Srid, entry: Srid) -> LiteError {
    LiteError::MixedSrid {
        collection: collection.to_string(),
        field: field.to_string(),
        index_srid: index.code(),
        row_srid: entry.code(),
    }
}

#[cfg(test)]
#[path = "index_tests.rs"]
mod tests;
