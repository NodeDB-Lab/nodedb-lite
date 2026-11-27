// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
use nodedb_types::columnar::ColumnDef;
use nodedb_types::geometry::{Geometry, Srid};
use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::engine::fts::FtsCollectionManager;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::engine::vector::{VectorIndexKey, VectorState};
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

/// A commit registry for vector index writes that run without a database.
fn registry() -> Arc<crate::engine::fts::critical::CriticalCommits> {
    Arc::new(crate::engine::fts::critical::CriticalCommits::default())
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

async fn vector_state() -> Arc<VectorState<crate::storage::pagedb_storage::PagedbStorageMem>> {
    let storage = Arc::new(
        crate::storage::pagedb_storage::PagedbStorageMem::open_in_memory()
            .await
            .expect("in-memory pagedb"),
    );
    let memory = crate::query::engine::test_scoped_memory(
        &crate::query::engine::test_governor(),
        EngineId::Vector,
    );
    Arc::new(VectorState::new(storage, 64, memory))
}

fn vector_columns() -> Vec<ColumnDef> {
    vec![
        ColumnDef::required("id", ColumnType::Int64),
        ColumnDef::nullable("emb", ColumnType::Vector(3)),
    ]
}

fn row_object(columns: &[ColumnDef], values: &[Value]) -> Value {
    Value::Object(
        columns
            .iter()
            .zip(values)
            .map(|(column, value)| (column.name.clone(), value.clone()))
            .collect(),
    )
}

/// Stage `before` to `after` for row "1" and commit it alone.
async fn commit_row_change(
    state: &Arc<VectorState<crate::storage::pagedb_storage::PagedbStorageMem>>,
    before: Option<&Value>,
    after: Option<&Value>,
) -> Result<(), LiteError> {
    let columns = vector_columns();
    let mut group = PreparedVectorGroup::begin(state).await;
    let change = RowVectorChange {
        collection: "test",
        row_id: "1",
        columns: &columns,
        before,
        after,
    };
    let ordinal = next_system_ordinal(OrdinalAdmission::for_tests());
    stage_row_vector_change(&mut group, &**state, change, ordinal).await?;
    group.commit(registry()).await
}

#[tokio::test]
async fn staged_row_vectors_index_bind_and_deindex() {
    let state = vector_state().await;
    let values = vec![
        Value::Integer(1),
        Value::Array(vec![
            Value::Float(1.0),
            Value::Float(2.0),
            Value::Float(3.0),
        ]),
    ];
    let row = row_object(&vector_columns(), &values);

    commit_row_change(&state, None, Some(&row))
        .await
        .expect("index update must succeed");
    {
        let hnsw = state.hnsw_indices.lock().expect("lock");
        assert_eq!(
            hnsw.get(&VectorIndexKey::new("test", "emb"))
                .map(|i| i.live_count()),
            Some(1)
        );
    }
    assert_eq!(
        state
            .vector_id_map
            .lock()
            .expect("lock")
            .doc_id(&VectorIndexKey::new("test", "emb"), 0),
        Some("1")
    );

    commit_row_change(&state, Some(&row), None)
        .await
        .expect("deindex must succeed");
    let hnsw = state.hnsw_indices.lock().expect("lock");
    assert_eq!(
        hnsw.get(&VectorIndexKey::new("test", "emb"))
            .map(|i| i.live_count()),
        Some(0)
    );
}

#[tokio::test]
async fn staged_row_vectors_refuse_a_value_of_the_wrong_width() {
    let state = vector_state().await;
    let values = vec![
        Value::Integer(1),
        Value::Array(vec![Value::Float(1.0), Value::Float(2.0)]),
    ];
    let row = row_object(&vector_columns(), &values);
    let err = commit_row_change(&state, None, Some(&row))
        .await
        .expect_err("a 2-wide value in a 3-wide column must fail");
    assert!(matches!(err, LiteError::DataException { .. }), "{err:?}");
    assert!(state.hnsw_indices.lock().expect("lock").is_empty());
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
