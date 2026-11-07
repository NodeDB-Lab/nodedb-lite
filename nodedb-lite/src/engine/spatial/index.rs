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
        self.next_id += 1;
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
    pub fn checkpoint_all(&self) -> Vec<(String, String, Vec<u8>)> {
        let mut results = Vec::new();
        for ((collection, field), tree) in &self.indices {
            match tree.checkpoint_to_bytes(None) {
                Ok(bytes) => results.push((collection.clone(), field.clone(), bytes)),
                Err(e) => {
                    tracing::error!(
                        collection = %collection,
                        field = %field,
                        error = %e,
                        "spatial index checkpoint failed"
                    );
                }
            }
        }
        results
    }

    /// Return the data needed by the checkpoint module to persist full state.
    ///
    /// Returns `(rtree_checkpoints, doc_to_entry, next_id)`.
    pub fn checkpoint_data(&self) -> CheckpointData {
        (
            self.checkpoint_all(),
            self.doc_to_entry.clone(),
            self.next_id,
        )
    }

    /// Load a fully-restored checkpoint.
    ///
    /// Replaces the current in-memory state with the provided R-tree
    /// checkpoints and the exact `doc_id → entry_id` mapping that was
    /// serialised at flush time.
    pub fn load_checkpoint(
        &mut self,
        checkpoints: &[(String, String, Vec<u8>)],
        doc_to_entry: HashMap<DocKey, u64>,
        next_id: u64,
    ) {
        // Rebuild inverse map from the restored forward map.
        self.entry_to_doc = doc_to_entry
            .iter()
            .map(|((col, _field, doc_id), &eid)| (eid, (col.clone(), doc_id.clone())))
            .collect();
        self.doc_to_entry = doc_to_entry;
        self.next_id = next_id;
        for (collection, field, bytes) in checkpoints {
            match RTree::from_checkpoint(bytes, None, self.memory.clone()) {
                Ok(tree) => {
                    self.indices
                        .insert((collection.clone(), field.clone()), tree);
                }
                Err(e) => {
                    tracing::warn!(
                        collection = %collection,
                        field = %field,
                        error = %e,
                        "spatial R-tree restore failed; collection will be empty until rebuilt"
                    );
                }
            }
        }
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
mod tests {
    use std::sync::Arc;

    use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
    use nodedb_types::geometry::Geometry;
    use nodedb_types::{DatabaseId, TenantId};

    use super::*;

    /// Build a real, uncapped governor scoped to the spatial engine for tests.
    fn test_memory() -> ScopedMemory {
        let per_engine = usize::MAX / EngineId::ALL.len();
        let governor = Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: per_engine * EngineId::ALL.len(),
                engine_limits: EngineLimits::uniform(per_engine),
            })
            .expect("test governor"),
        );
        ScopedMemory::new(
            governor,
            DatabaseId::DEFAULT,
            TenantId::new(0),
            EngineId::Spatial,
        )
    }

    /// Index a WGS 84 point.
    fn put(mgr: &mut SpatialIndexManager, coll: &str, field: &str, id: &str, x: f64, y: f64) {
        let crs = CrsContext::builtin_only();
        mgr.index_document(coll, field, id, &wgs(x, y), &crs)
            .expect("a WGS 84 point indexes");
    }

    fn wgs(x: f64, y: f64) -> SridGeometry {
        SridGeometry::wgs84(Geometry::point(x, y))
    }

    fn in_srid(code: u32, x: f64, y: f64) -> SridGeometry {
        SridGeometry::new(Srid::new(code).expect("valid code"), Geometry::point(x, y))
    }

    #[test]
    fn index_and_search() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "location", "doc1", 10.0, 20.0);
        put(&mut mgr, "places", "location", "doc2", 11.0, 21.0);
        put(&mut mgr, "places", "location", "doc3", 50.0, 50.0);

        let results = mgr.search(
            "places",
            "location",
            &BoundingBox::new(9.0, 19.0, 12.0, 22.0),
        );
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn truncate_collection_empties_only_that_collection() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "loc", "doc1", 10.0, 20.0);
        put(&mut mgr, "places", "loc", "doc2", 11.0, 21.0);
        put(&mut mgr, "other", "loc", "doc9", 10.0, 20.0);

        let mut removed = mgr.truncate_collection("places");
        removed.sort();
        assert_eq!(
            removed,
            vec![
                ("loc".to_string(), "doc1".to_string()),
                ("loc".to_string(), "doc2".to_string())
            ]
        );
        let bbox = BoundingBox::new(9.0, 19.0, 12.0, 22.0);
        assert!(mgr.search("places", "loc", &bbox).is_empty());
        assert_eq!(mgr.search("other", "loc", &bbox).len(), 1);
        assert_eq!(
            mgr.collection_count(),
            2,
            "the emptied tree stays registered"
        );
        assert!(mgr.doc_id_for_entry(1).is_none());

        put(&mut mgr, "places", "loc", "doc3", 10.5, 20.5);
        assert_eq!(mgr.search("places", "loc", &bbox).len(), 1);
    }

    #[test]
    fn truncated_tree_accepts_a_new_srid() {
        let crs = CrsContext::builtin_only();
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "loc", "doc1", 10.0, 20.0);
        mgr.truncate_collection("places");
        mgr.index_document("places", "loc", "doc2", &in_srid(32650, 500.0, 600.0), &crs)
            .expect("an emptied tree takes the SRID of its next entry");
    }

    #[test]
    fn upsert_replaces_old_entry() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "loc", "doc1", 10.0, 20.0);
        put(&mut mgr, "places", "loc", "doc1", 50.0, 50.0);

        // Old location should not be found.
        let old = mgr.search("places", "loc", &BoundingBox::new(9.0, 19.0, 12.0, 22.0));
        assert!(old.is_empty());

        // New location should be found.
        let new = mgr.search("places", "loc", &BoundingBox::new(49.0, 49.0, 51.0, 51.0));
        assert_eq!(new.len(), 1);
    }

    #[test]
    fn remove_document() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "loc", "doc1", 10.0, 20.0);
        mgr.remove_document("places", "loc", "doc1");

        let results = mgr.search("places", "loc", &BoundingBox::new(0.0, 0.0, 180.0, 90.0));
        assert!(results.is_empty());
    }

    /// One document with a geometry in two fields keeps both entries:
    /// indexing the second field leaves the first field's entry in place.
    #[test]
    fn two_fields_of_one_document_index_apart() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "home", "doc1", 10.0, 20.0);
        put(&mut mgr, "places", "work", "doc1", 50.0, 50.0);
        let everywhere = BoundingBox::new(-180.0, -90.0, 180.0, 90.0);
        assert_eq!(mgr.search("places", "home", &everywhere).len(), 1);
        assert_eq!(mgr.search("places", "work", &everywhere).len(), 1);

        mgr.remove_document("places", "home", "doc1");
        assert!(mgr.search("places", "home", &everywhere).is_empty());
        assert_eq!(mgr.search("places", "work", &everywhere).len(), 1);
    }

    /// A projected geometry indexes its bbox in grid units, not degrees.
    #[test]
    fn a_projected_srid_indexes_in_its_grid() {
        let crs = CrsContext::builtin_only();
        let mut mgr = SpatialIndexManager::new(test_memory());
        mgr.index_document(
            "sites",
            "loc",
            "a",
            &in_srid(32650, 500_000.0, 4_000_000.0),
            &crs,
        )
        .expect("UTM 50N indexes");
        let hits = mgr.search(
            "sites",
            "loc",
            &BoundingBox::new(499_000.0, 3_999_000.0, 501_000.0, 4_001_000.0),
        );
        assert_eq!(hits.len(), 1);
        mgr.check_srid("sites", "loc", Srid::new(32650).expect("valid"))
            .expect("the index SRID is accepted");
    }

    /// A geometry in another SRID than the tree's is refused, and the
    /// refusal changes no index. Origin refuses the same write.
    #[test]
    fn a_mixed_srid_write_is_refused() {
        let crs = CrsContext::builtin_only();
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "loc", "doc1", 10.0, 20.0);

        let err = mgr
            .index_document("places", "loc", "doc2", &in_srid(32650, 1.0, 2.0), &crs)
            .expect_err("a UTM point in a WGS 84 tree is refused");
        assert!(
            matches!(
                err,
                LiteError::MixedSrid {
                    index_srid: 4326,
                    row_srid: 32650,
                    ..
                }
            ),
            "{err:?}"
        );
        // Replacing the only entry with another SRID is refused too.
        let err = mgr
            .index_document("places", "loc", "doc1", &in_srid(32650, 1.0, 2.0), &crs)
            .expect_err("the tree keeps its SRID while it holds an entry");
        assert!(matches!(err, LiteError::MixedSrid { .. }), "{err:?}");
        let everywhere = BoundingBox::new(-180.0, -90.0, 180.0, 90.0);
        assert_eq!(mgr.search("places", "loc", &everywhere).len(), 1);

        let err = mgr
            .check_srid("places", "loc", Srid::new(32650).expect("valid"))
            .expect_err("a query in another SRID is refused");
        assert!(matches!(err, LiteError::MixedSrid { .. }), "{err:?}");
    }

    #[test]
    fn an_undefined_srid_is_a_data_exception() {
        let crs = CrsContext::builtin_only();
        let mut mgr = SpatialIndexManager::new(test_memory());
        let err = mgr
            .index_document("places", "loc", "doc1", &in_srid(999, 1.0, 2.0), &crs)
            .expect_err("SRID 999 is not defined");
        assert!(matches!(err, LiteError::DataException { .. }), "{err:?}");
        assert!(mgr.is_empty());
    }

    #[test]
    fn an_empty_geometry_removes_the_entry() {
        let crs = CrsContext::builtin_only();
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "places", "loc", "doc1", 10.0, 20.0);
        let empty = SridGeometry::wgs84(Geometry::empty_point());
        mgr.index_document("places", "loc", "doc1", &empty, &crs)
            .expect("an EMPTY geometry is accepted");
        assert_eq!(mgr.total_entries(), 0);
    }

    #[test]
    fn checkpoint_restore_roundtrip() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        for i in 0..50 {
            put(
                &mut mgr,
                "buildings",
                "geom",
                &format!("b{i}"),
                i as f64 * 0.5,
                i as f64 * 0.3,
            );
        }

        let checkpoints = mgr.checkpoint_all();
        assert_eq!(checkpoints.len(), 1);

        let restored = SpatialIndexManager::restore_all(&checkpoints, test_memory());
        assert_eq!(restored.total_entries(), 50);

        let results = restored.search(
            "buildings",
            "geom",
            &BoundingBox::new(-180.0, -90.0, 180.0, 90.0),
        );
        assert_eq!(results.len(), 50);
    }

    #[test]
    fn nearest_neighbor() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "pois", "loc", "a", 0.0, 0.0);
        put(&mut mgr, "pois", "loc", "b", 10.0, 10.0);
        put(&mut mgr, "pois", "loc", "c", 1.0, 1.0);

        let nn = mgr.nearest("pois", "loc", 0.5, 0.5, 2);
        assert_eq!(nn.len(), 2);
    }

    #[test]
    fn rebuild_from_documents() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        let crs = CrsContext::builtin_only();
        let docs: Vec<(String, SridGeometry)> = (0..100)
            .map(|i| (format!("d{i}"), wgs(i as f64 * 0.1, i as f64 * 0.1)))
            .collect();
        mgr.rebuild_from_documents("col", "geom", &docs, &crs)
            .expect("one SRID rebuilds");
        assert_eq!(mgr.total_entries(), 100);
        let tree = mgr
            .indices
            .get(&("col".to_string(), "geom".to_string()))
            .expect("tree");
        assert_eq!(tree.srid(), Srid::WGS84);
    }

    #[test]
    fn rebuild_refuses_mixed_srids() {
        let crs = CrsContext::builtin_only();
        let mut mgr = SpatialIndexManager::new(test_memory());
        let docs = vec![
            ("a".to_string(), wgs(1.0, 2.0)),
            ("b".to_string(), in_srid(32650, 1.0, 2.0)),
        ];
        let err = mgr
            .rebuild_from_documents("col", "geom", &docs, &crs)
            .expect_err("two SRIDs in one tree are refused");
        assert!(matches!(err, LiteError::MixedSrid { .. }), "{err:?}");
        assert!(mgr.is_empty());
    }

    #[test]
    fn multiple_collections() {
        let mut mgr = SpatialIndexManager::new(test_memory());
        put(&mut mgr, "a", "loc", "d1", 0.0, 0.0);
        put(&mut mgr, "b", "loc", "d1", 50.0, 50.0);

        assert_eq!(mgr.collection_count(), 2);

        let a_results = mgr.search("a", "loc", &BoundingBox::new(-1.0, -1.0, 1.0, 1.0));
        assert_eq!(a_results.len(), 1);

        let b_results = mgr.search("b", "loc", &BoundingBox::new(-1.0, -1.0, 1.0, 1.0));
        assert!(b_results.is_empty());
    }
}
