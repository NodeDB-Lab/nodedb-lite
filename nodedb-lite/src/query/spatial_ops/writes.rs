// SPDX-License-Identifier: Apache-2.0
//! Spatial write operations: Insert and Delete.

use nodedb_types::Surrogate;
use nodedb_types::geometry::SridGeometry;
use nodedb_types::result::QueryResult;

use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

/// `SpatialOp::Insert` — index a geometry for a document surrogate.
///
/// The surrogate is used as the stable doc ID string, matching the
/// hex-encoded key that Origin uses so that cross-engine prefilter
/// bitmap intersects work without translation.
///
/// Fails with `MixedSrid` when the field's index holds another SRID, and
/// with `DataException` for an undefined SRID. A refused insert stages no
/// sync entry. The entry stamps an ordinal drawn under `admission`.
pub(crate) fn spatial_insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: OrdinalAdmission<'_>,
    collection: &str,
    field: &str,
    surrogate: Surrogate,
    geometry: &SridGeometry,
) -> Result<QueryResult, LiteError> {
    let doc_id = surrogate.0.to_string();
    let crs = engine.crs_context();
    let ordinal = next_system_ordinal(admission);
    engine
        .spatial
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?
        .index_document(collection, field, &doc_id, geometry, &crs, ordinal)?;
    // Stage for durable sync outbound. Staging writes no storage.
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(q) = &engine.spatial_outbound {
        q.stage_insert(collection, field, &doc_id, geometry);
    }
    Ok(QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected: 1,
        command: None,
    })
}

/// `SpatialOp::Delete` — remove a document's geometry from the R-tree index.
/// The entry ends at an ordinal drawn under `admission`.
pub(crate) fn spatial_delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: OrdinalAdmission<'_>,
    collection: &str,
    field: &str,
    surrogate: Option<Surrogate>,
) -> Result<QueryResult, LiteError> {
    // No surrogate means no row to remove.
    let Some(surrogate) = surrogate else {
        return Ok(QueryResult {
            columns: vec![],
            rows: vec![],
            rows_affected: 0,
            command: None,
        });
    };
    let doc_id = surrogate.0.to_string();
    let ordinal = next_system_ordinal(admission);
    engine
        .spatial
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?
        .remove_document(collection, field, &doc_id, ordinal);
    // Stage for durable sync outbound.
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(q) = &engine.spatial_outbound {
        q.stage_delete(collection, field, &doc_id);
    }
    Ok(QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected: 1,
        command: None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use nodedb_crs::CrsContext;
    use nodedb_types::BoundingBox;
    use nodedb_types::Surrogate;
    use nodedb_types::geometry::{Geometry, SridGeometry};

    use crate::engine::spatial::SpatialIndexManager;

    fn make_mgr() -> Arc<Mutex<SpatialIndexManager>> {
        let governor = crate::query::engine::test_governor();
        Arc::new(Mutex::new(SpatialIndexManager::new(
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Spatial),
        )))
    }

    fn point(x: f64, y: f64) -> SridGeometry {
        SridGeometry::wgs84(Geometry::point(x, y))
    }

    #[test]
    fn insert_indexes_geometry() {
        let mgr = make_mgr();
        let doc_id = Surrogate(42).0.to_string();
        mgr.lock()
            .unwrap()
            .index_document(
                "col",
                "geom",
                &doc_id,
                &point(10.0, 20.0),
                &CrsContext::builtin_only(),
                1,
            )
            .unwrap();
        let guard = mgr.lock().unwrap();
        let hits = guard.search("col", "geom", &BoundingBox::new(9.0, 19.0, 11.0, 21.0));
        assert_eq!(hits.len(), 1);
    }

    #[test]
    fn delete_removes_geometry() {
        let mgr = make_mgr();
        let doc_id = Surrogate(7).0.to_string();
        mgr.lock()
            .unwrap()
            .index_document(
                "col",
                "geom",
                &doc_id,
                &point(10.0, 20.0),
                &CrsContext::builtin_only(),
                1,
            )
            .unwrap();
        mgr.lock()
            .unwrap()
            .remove_document("col", "geom", &doc_id, 2);
        let guard = mgr.lock().unwrap();
        let hits = guard.search("col", "geom", &BoundingBox::new(0.0, 0.0, 180.0, 90.0));
        assert!(hits.is_empty());
    }
}
