// SPDX-License-Identifier: Apache-2.0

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

/// A fresh system-time ordinal for one test write.
fn tick() -> i64 {
    crate::runtime::next_system_ordinal(
        crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
    )
}

/// Index a WGS 84 point.
fn put(mgr: &mut SpatialIndexManager, coll: &str, field: &str, id: &str, x: f64, y: f64) {
    let crs = CrsContext::builtin_only();
    mgr.index_document(coll, field, id, &wgs(x, y), &crs, tick())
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
    mgr.index_document(
        "places",
        "loc",
        "doc2",
        &in_srid(32650, 500.0, 600.0),
        &crs,
        tick(),
    )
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
    mgr.remove_document("places", "loc", "doc1", tick());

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

    mgr.remove_document("places", "home", "doc1", tick());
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
        tick(),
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
        .index_document(
            "places",
            "loc",
            "doc2",
            &in_srid(32650, 1.0, 2.0),
            &crs,
            tick(),
        )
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
        .index_document(
            "places",
            "loc",
            "doc1",
            &in_srid(32650, 1.0, 2.0),
            &crs,
            tick(),
        )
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
        .index_document(
            "places",
            "loc",
            "doc1",
            &in_srid(999, 1.0, 2.0),
            &crs,
            tick(),
        )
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
    mgr.index_document("places", "loc", "doc1", &empty, &crs, tick())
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

    let (checkpoints, documents, next_id) = mgr.checkpoint_data().expect("checkpoint");
    assert_eq!(checkpoints.len(), 1);

    let mut restored = SpatialIndexManager::new(test_memory());
    restored
        .load_checkpoint(&checkpoints, documents, next_id)
        .expect("restore");
    assert_eq!(restored.total_entries(), 50);

    let results = restored.search(
        "buildings",
        "geom",
        &BoundingBox::new(-180.0, -90.0, 180.0, 90.0),
    );
    assert_eq!(results.len(), 50);
}

#[test]
fn exhausted_entry_ids_preserve_the_replaced_geometry() {
    let mut manager = SpatialIndexManager::new(test_memory());
    put(&mut manager, "c", "f", "d", 1.0, 1.0);
    manager.next_id = u64::MAX;
    let error = manager
        .index_document(
            "c",
            "f",
            "d",
            &wgs(50.0, 50.0),
            &CrsContext::builtin_only(),
            tick(),
        )
        .unwrap_err();
    assert!(matches!(error, LiteError::ProgramLimitExceeded { .. }));
    assert_eq!(
        manager
            .search("c", "f", &BoundingBox::new(0.0, 0.0, 2.0, 2.0))
            .len(),
        1
    );
    assert_eq!(manager.ended_len("c", "f"), 0);
}

#[test]
fn exhausted_rebuild_ids_preserve_all_existing_bindings() {
    let mut manager = SpatialIndexManager::new(test_memory());
    put(&mut manager, "c", "f", "d", 1.0, 1.0);
    manager.next_id = u64::MAX;
    let documents = vec![("new".to_owned(), wgs(50.0, 50.0))];
    let error = manager
        .rebuild_from_documents("c", "f", &documents, &CrsContext::builtin_only())
        .unwrap_err();
    assert!(matches!(error, LiteError::ProgramLimitExceeded { .. }));
    let hits = manager.search("c", "f", &BoundingBox::new(0.0, 0.0, 2.0, 2.0));
    assert_eq!(hits.len(), 1);
    assert_eq!(manager.doc_id_for_entry(hits[0].id), Some("d"));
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
