// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
use nodedb_types::columnar::ColumnDef;
use nodedb_types::geometry::{Geometry, Srid};
use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::engine::fts::FtsCollectionManager;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::runtime::next_system_ordinal;

fn crs() -> CrsContext<'static> {
    CrsContext::builtin_only()
}

/// The system-time ordinal of one test write.
fn ordinal() -> i64 {
    next_system_ordinal(OrdinalAdmission::for_tests())
}

/// Index row `row_id` of collection `test` at a fresh ordinal.
fn index_test_row(
    row_id: &str,
    columns: &[ColumnDef],
    values: &[Value],
    spatial: &Mutex<SpatialIndexManager>,
    text: &Mutex<FtsCollectionManager>,
) -> Result<(), LiteError> {
    let row = IndexedRow {
        collection: "test",
        row_id,
        columns,
        values,
    };
    index_row(row, spatial, text, &crs(), ordinal())
}

/// Build a real, uncapped governor for these index-integration tests.
fn test_governor() -> Arc<MemoryGovernor> {
    let per_engine = usize::MAX / EngineId::ALL.len();
    Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: per_engine * EngineId::ALL.len(),
            engine_limits: EngineLimits::uniform(per_engine),
        })
        .expect("test governor"),
    )
}

/// Build a `ScopedMemory` bound to the spatial engine for these tests.
fn test_spatial_memory() -> nodedb_mem::ScopedMemory {
    nodedb_mem::ScopedMemory::new(
        test_governor(),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Spatial,
    )
}

#[test]
fn index_row_routes_geometry() {
    let columns = vec![
        ColumnDef::required("id", ColumnType::Int64),
        ColumnDef::nullable("geom", ColumnType::Geometry),
    ];
    let values = vec![
        Value::Integer(1),
        Value::Geometry(SridGeometry::wgs84(Geometry::Point {
            coordinates: [10.0, 20.0],
        })),
    ];

    let spatial = Mutex::new(SpatialIndexManager::new(test_spatial_memory()));
    let text = Mutex::new(FtsCollectionManager::new(test_governor()));

    index_test_row("1", &columns, &values, &spatial, &text).expect("index update must succeed");

    let spatial = spatial.lock().expect("lock");
    assert!(!spatial.is_empty());
}

/// A row whose geometry is in another SRID than the column's index is
/// refused before any index changes, as Origin refuses it.
#[test]
fn a_row_in_another_srid_is_refused() {
    let columns = vec![
        ColumnDef::required("id", ColumnType::Int64),
        ColumnDef::nullable("geom", ColumnType::Geometry),
    ];
    let wgs = vec![
        Value::Integer(1),
        Value::Geometry(SridGeometry::wgs84(Geometry::point(10.0, 20.0))),
    ];
    let utm = vec![
        Value::Integer(2),
        Value::Geometry(SridGeometry::new(
            Srid::new(32650).expect("valid code"),
            Geometry::point(500_000.0, 4_000_000.0),
        )),
    ];
    let spatial = Mutex::new(SpatialIndexManager::new(test_spatial_memory()));
    let text = Mutex::new(FtsCollectionManager::new(test_governor()));
    index_test_row("1", &columns, &wgs, &spatial, &text).expect("first row");

    let geometries = row_geometries(&columns, &utm, &crs()).expect("geometries");
    let mut stored = false;
    let err = store_with_geometries(
        "test",
        "2",
        &geometries,
        &spatial,
        &crs(),
        ordinal(),
        || {
            stored = true;
            Ok(())
        },
    )
    .expect_err("the check refuses the second SRID");
    assert!(matches!(err, LiteError::MixedSrid { .. }), "{err:?}");
    assert!(!stored, "a refused row is never stored");
    let err = index_test_row("2", &columns, &utm, &spatial, &text)
        .expect_err("indexing refuses the second SRID");
    assert!(matches!(err, LiteError::MixedSrid { .. }), "{err:?}");
    assert_eq!(spatial.lock().expect("lock").total_entries(), 1);
}

/// A GeoJSON string with a `crs` member indexes in the SRID it names.
#[test]
fn a_geojson_string_keeps_its_srid() {
    let columns = vec![
        ColumnDef::required("id", ColumnType::Int64),
        ColumnDef::nullable("geom", ColumnType::Geometry),
    ];
    let values = vec![
        Value::Integer(1),
        Value::String(
            r#"{"type":"Point","coordinates":[500000.0,4000000.0],
                "crs":{"type":"name","properties":{"name":"EPSG:32650"}}}"#
                .into(),
        ),
    ];
    let spatial = Mutex::new(SpatialIndexManager::new(test_spatial_memory()));
    let text = Mutex::new(FtsCollectionManager::new(test_governor()));
    index_test_row("1", &columns, &values, &spatial, &text).expect("indexes");
    let guard = spatial.lock().expect("lock");
    guard
        .check_srid("test", "geom", Srid::new(32650).expect("valid code"))
        .expect("the tree is in EPSG:32650");
    assert!(guard.check_srid("test", "geom", Srid::WGS84).is_err());
}

#[test]
fn index_row_routes_text() {
    let columns = vec![
        ColumnDef::required("id", ColumnType::Int64),
        ColumnDef::required("body", ColumnType::String),
    ];
    let values = vec![
        Value::Integer(1),
        Value::String("hello world search test".into()),
    ];

    let spatial = Mutex::new(SpatialIndexManager::new(test_spatial_memory()));
    let text = Mutex::new(FtsCollectionManager::new(test_governor()));

    index_test_row("1", &columns, &values, &spatial, &text).expect("index update must succeed");

    let text = text.lock().expect("lock");
    assert!(
        !text.is_empty(),
        "text FTS index should have entries after indexing a String column"
    );
}

#[test]
fn index_row_skips_non_indexable() {
    let columns = vec![
        ColumnDef::required("id", ColumnType::Int64),
        ColumnDef::required("count", ColumnType::Int64),
    ];
    let values = vec![Value::Integer(1), Value::Integer(42)];

    let spatial = Mutex::new(SpatialIndexManager::new(test_spatial_memory()));
    let text = Mutex::new(FtsCollectionManager::new(test_governor()));

    index_test_row("1", &columns, &values, &spatial, &text).expect("index update must succeed");

    // No indexes should be populated for Int64 columns.
    assert!(spatial.lock().expect("lock").is_empty());
    assert!(
        text.lock().expect("lock").is_empty(),
        "no text index for Int64 columns"
    );
}
