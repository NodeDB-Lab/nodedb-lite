//! Index integration for strict and columnar collections.
//!
//! Provides helper functions to maintain secondary indexes (R-tree, HNSW,
//! text/BM25) when rows are inserted or deleted from strict or columnar
//! collections. These indexes enable spatial queries, vector search, and
//! full-text search over typed collections.
//!
//! Uses the existing per-collection index infrastructure in NodeDbLite
//! (HNSW indices, spatial manager, text indices) — the same indexes used
//! by schemaless document collections.
//!
//! Callers: `NodeDbLite` indexes a row's geometries in the same spatial
//! guard as their SRID check, so the stored row and the R-tree never
//! disagree. A strict row's entries go in before its async write, through
//! `PendingGeometries`. A columnar row's synchronous write runs inside the
//! guard, through `store_with_geometries`. Text and vector columns follow
//! the write, through `index_row_text` and `index_row_vectors`.
//! `deindex_row_text` and `deindex_row_vectors` run before `delete()` to
//! remove a row's entries. Vector columns reach their HNSW
//! index through `engine::vector::resident`, which loads an evicted index
//! back first.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_crs::CrsContext;
use nodedb_types::columnar::ColumnType;
use nodedb_types::geometry::SridGeometry;
use nodedb_types::value::Value;

use crate::engine::fts::FtsCollectionManager;
use crate::engine::spatial::SpatialIndexManager;
use crate::engine::vector::VectorState;
use crate::engine::vector::nodes::{encode_sidecar, unbind_node, upsert_node};
use crate::engine::vector::resident::lock_resident;
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

/// Index a row from a strict or columnar collection into its spatial and
/// text indexes: GEOMETRY → R-tree, STRING → text/BM25 (see
/// [`index_row_text`]). VECTOR columns go through [`index_row_vectors`].
///
/// `collection` is the collection name (used as the index key).
/// `row_id` is the row's text-index id ([`row_id`]).
/// `columns` are the column definitions from the schema.
/// `values` are the row's values in schema order.
///
/// Fails with `MixedSrid` or `DataException` as `row_geometries` and
/// `index_geometries` do. Every geometry column is checked before any
/// index changes.
pub fn index_row(
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
    values: &[Value],
    spatial: &Mutex<SpatialIndexManager>,
    fts: &Mutex<FtsCollectionManager>,
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    let geometries = row_geometries(columns, values, crs)?;
    if !geometries.is_empty() {
        index_geometries(
            collection,
            row_id,
            &geometries,
            &mut spatial.lock_or_recover(),
            crs,
        )?;
    }
    index_row_text(collection, row_id, columns, values, fts)
}

/// Index `geometries` of the row `row_id` under one held spatial guard.
///
/// Fails with `MixedSrid` for a geometry in another SRID than its field's
/// index. Every geometry is checked before any index changes, so a refusal
/// changes no index.
pub(crate) fn index_geometries(
    collection: &str,
    row_id: &str,
    geometries: &[(&str, SridGeometry)],
    spatial: &mut SpatialIndexManager,
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    for (field, geom) in geometries.iter().filter(|(_, g)| !g.is_empty()) {
        spatial.check_srid(collection, field, geom.srid)?;
    }
    for (field, geom) in geometries {
        spatial.index_document(collection, field, row_id, geom, crs)?;
    }
    Ok(())
}

/// Run `store`, the write of a row, with the row's SRID check and its
/// spatial index entries under one spatial guard.
///
/// No other writer changes a tree between the check and the entries, so a
/// stored row is always indexed. A refused geometry runs no `store`. A
/// failed `store` changes no index. `store` must not block on the spatial
/// lock. A row with no geometry runs `store` without the lock.
pub(crate) fn store_with_geometries<T>(
    collection: &str,
    row_id: &str,
    geometries: &[(&str, SridGeometry)],
    spatial: &Mutex<SpatialIndexManager>,
    crs: &CrsContext<'_>,
    store: impl FnOnce() -> Result<T, LiteError>,
) -> Result<T, LiteError> {
    if geometries.is_empty() {
        return store();
    }
    let mut spatial = spatial.lock_or_recover();
    for (field, geom) in geometries.iter().filter(|(_, g)| !g.is_empty()) {
        spatial.check_srid(collection, field, geom.srid)?;
    }
    let stored = store()?;
    index_geometries(collection, row_id, geometries, &mut spatial, crs)?;
    Ok(stored)
}

/// The spatial entries of a row indexed before its row is stored. Dropped
/// before [`Self::keep`], it removes them, so a row write that fails or is
/// cancelled leaves no entry behind.
pub(crate) struct PendingGeometries<'a> {
    spatial: &'a Mutex<SpatialIndexManager>,
    collection: &'a str,
    row_id: &'a str,
    fields: Vec<&'a str>,
}

impl<'a> PendingGeometries<'a> {
    /// Index `geometries` of the row `row_id` ahead of its write, as
    /// [`index_geometries`] does. The SRID check and the entries take one
    /// guard, so every later writer sees the entries.
    ///
    /// The caller must hold the row's primary key absent, so no stored row
    /// owns an entry the index replaces.
    pub(crate) fn index(
        collection: &'a str,
        row_id: &'a str,
        geometries: &[(&'a str, SridGeometry)],
        spatial: &'a Mutex<SpatialIndexManager>,
        crs: &CrsContext<'_>,
    ) -> Result<Self, LiteError> {
        if !geometries.is_empty() {
            index_geometries(
                collection,
                row_id,
                geometries,
                &mut spatial.lock_or_recover(),
                crs,
            )?;
        }
        Ok(Self {
            spatial,
            collection,
            row_id,
            fields: geometries.iter().map(|(field, _)| *field).collect(),
        })
    }

    /// Keep the entries: the row is stored.
    pub(crate) fn keep(mut self) {
        self.fields.clear();
    }
}

impl Drop for PendingGeometries<'_> {
    fn drop(&mut self) {
        if self.fields.is_empty() {
            return;
        }
        let mut spatial = self.spatial.lock_or_recover();
        for field in &self.fields {
            spatial.remove_document(self.collection, field, self.row_id);
        }
    }
}

/// The geometries of a row's GEOMETRY columns, with their column names,
/// each in an SRID `crs` defines. A value that holds no geometry is
/// skipped.
///
/// Fails with `DataException` for an SRID `crs` does not define.
pub(crate) fn row_geometries<'c>(
    columns: &'c [nodedb_types::columnar::ColumnDef],
    values: &[Value],
    crs: &CrsContext<'_>,
) -> Result<Vec<(&'c str, SridGeometry)>, LiteError> {
    let mut out = Vec::new();
    for (col, val) in columns.iter().zip(values) {
        if !matches!(col.column_type, ColumnType::Geometry) {
            continue;
        }
        if let Some(geom) = SridGeometry::from_value(val, crs)? {
            nodedb_spatial::TreeSrid::resolve(geom.srid, crs)?;
            out.push((col.name.as_str(), geom));
        }
    }
    Ok(out)
}

/// Index a row's STRING columns: each under `"{collection}:{column}"`, and
/// all of them together in the whole-document index, replacing what the row
/// held before. A column that is NULL or empty stops matching.
///
/// Shares [`FtsCollectionManager::index_document_fields`] with schemaless
/// documents, so a strict row and a document are searched the same way.
pub fn index_row_text(
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
    values: &[Value],
    fts: &Mutex<FtsCollectionManager>,
) -> Result<(), LiteError> {
    let text_columns = row_text_fields(columns, values);
    fts.lock_or_recover()
        .index_document_fields(collection, row_id, &text_columns)
        .map(|_| ())
}

pub(crate) fn row_text_fields(
    columns: &[nodedb_types::columnar::ColumnDef],
    values: &[Value],
) -> HashMap<String, Value> {
    columns
        .iter()
        .zip(values)
        .filter(|(col, _)| matches!(col.column_type, ColumnType::String))
        .map(|(col, val)| (col.name.clone(), val.clone()))
        .collect()
}

/// Index a spatial-profile columnar row's Point geometry as a geohash in
/// the `"{collection}:_geohash"` text index, for prefix proximity queries.
/// A row with no geographic Point geometry, or a collection with no spatial
/// profile, indexes nothing.
///
/// Fails with `DataException` for an SRID `crs` does not define.
pub fn index_geohash(
    collection: &str,
    row_id: &str,
    schema: &nodedb_types::columnar::ColumnarSchema,
    profile: Option<&nodedb_types::columnar::ColumnarProfile>,
    values: &[Value],
    fts: &Mutex<FtsCollectionManager>,
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    let Some(profile) = profile else {
        return Ok(());
    };
    let Some((_, geom)) =
        crate::engine::columnar::spatial_profile::extract_geometry(schema, profile, values, crs)?
    else {
        return Ok(());
    };
    let Some(hash) = crate::engine::columnar::spatial_profile::compute_geohash(&geom, crs)? else {
        return Ok(());
    };
    fts.lock_or_recover()
        .index_field(collection, "_geohash", row_id, &hash)
}

/// Remove a row from every text index of its collection.
///
/// R-tree spatial removal requires the original geometry (uses
/// `SpatialIndexManager.remove_document` directly). HNSW uses soft-delete
/// (tombstone) which doesn't need the original vector — call
/// `HnswIndex.delete(node_id)` directly when the node ID is known.
pub fn deindex_row_text(
    collection: &str,
    row_id: &str,
    fts: &Mutex<FtsCollectionManager>,
) -> Result<(), LiteError> {
    fts.lock_or_recover()
        .remove_document_fields(collection, row_id)
}

/// Remove the R-tree entry of every GEOMETRY column of the row `row_id`.
pub(crate) fn deindex_row_geometries(
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
    spatial: &Mutex<SpatialIndexManager>,
) {
    let mut fields = columns
        .iter()
        .filter(|col| matches!(col.column_type, ColumnType::Geometry))
        .peekable();
    if fields.peek().is_none() {
        return;
    }
    let mut spatial = spatial.lock_or_recover();
    for col in fields {
        spatial.remove_document(collection, &col.name, row_id);
    }
}

/// The text-index id of a strict or columnar row: its primary-key values,
/// in schema order, joined by `:`.
pub(crate) fn row_id(columns: &[nodedb_types::columnar::ColumnDef], values: &[Value]) -> String {
    columns
        .iter()
        .zip(values)
        .filter(|(col, _)| col.primary_key)
        .map(|(_, val)| pk_row_id(val))
        .collect::<Vec<_>>()
        .join(":")
}

/// The text-index id of a row with a single-column primary key.
pub(crate) fn pk_row_id(pk: &Value) -> String {
    match pk {
        Value::Integer(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Uuid(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// Index a row's VECTOR columns into their HNSW indexes, keyed
/// `"{collection}:{column}"`, and bind each node to `row_id`, replacing the
/// node `row_id` held before, and encode it into the codec sidecar when the
/// index config calls for one. The vector is made durable first, as every
/// other vector insert does. A NULL value indexes nothing.
///
/// Fails with `DataException` for a value that is not a vector of the
/// column's width, and propagates a storage or index error.
pub(crate) async fn index_row_vectors<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
    values: &[Value],
) -> Result<(), LiteError> {
    for (col, value) in columns.iter().zip(values) {
        let ColumnType::Vector(dim) = &col.column_type else {
            continue;
        };
        let Some(vector) = vector_value(collection, &col.name, value, *dim as usize)? else {
            continue;
        };
        let index_key = format!("{collection}:{}", col.name);
        let op = crate::engine::vector::durable::put_op(&index_key, row_id, &vector);
        vector_state
            .storage
            .batch_write(std::slice::from_ref(&op))
            .await?;
        let node = upsert_node(vector_state, &index_key, row_id, &vector).await?;
        encode_sidecar(vector_state, &index_key, node, &vector)?;
    }
    Ok(())
}

/// Remove a row's VECTOR column entries: the durable vector, and the live
/// node bound to `row_id`, loading an evicted index back first. A tombstone
/// an evicted index missed would bring the vector back.
pub(crate) async fn deindex_row_vectors<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
) -> Result<(), LiteError> {
    for col in columns {
        if !matches!(col.column_type, ColumnType::Vector(_)) {
            continue;
        }
        let index_key = format!("{collection}:{}", col.name);
        crate::engine::vector::durable::remove(&*vector_state.storage, &index_key, row_id).await?;
        let mut indices = lock_resident(vector_state, &index_key).await?;
        unbind_node(
            vector_state,
            indices.get_mut(&index_key),
            &index_key,
            row_id,
        );
    }
    Ok(())
}

/// The vector a VECTOR column value holds: an array of numbers or packed
/// little-endian f32 bytes, exactly `dim` wide. `None` for NULL.
fn vector_value(
    collection: &str,
    column: &str,
    value: &Value,
    dim: usize,
) -> Result<Option<Vec<f32>>, LiteError> {
    let vector: Vec<f32> = match value {
        Value::Null => return Ok(None),
        Value::Array(arr) => arr
            .iter()
            .map(|v| match v {
                Value::Float(f) => Ok(*f as f32),
                Value::Integer(n) => Ok(*n as f32),
                other => Err(LiteError::DataException {
                    detail: format!(
                        "vector column '{column}' of '{collection}' holds a non-numeric \
                         component: {other:?}"
                    ),
                }),
            })
            .collect::<Result<_, _>>()?,
        Value::Bytes(b) => {
            let (chunks, rest) = b.as_chunks::<4>();
            if !rest.is_empty() {
                return Err(LiteError::DataException {
                    detail: format!(
                        "vector column '{column}' of '{collection}' holds {} bytes, \
                         not a multiple of 4",
                        b.len()
                    ),
                });
            }
            chunks.iter().map(|c| f32::from_le_bytes(*c)).collect()
        }
        other => {
            return Err(LiteError::DataException {
                detail: format!(
                    "vector column '{column}' of '{collection}' holds a non-vector value: \
                     {other:?}"
                ),
            });
        }
    };
    nodedb_vector::error::check_dim(dim, vector.len())?;
    Ok(Some(vector))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
    use nodedb_types::columnar::ColumnDef;
    use nodedb_types::geometry::{Geometry, Srid};
    use nodedb_types::{DatabaseId, TenantId};

    use super::*;
    use crate::engine::fts::FtsCollectionManager;

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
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

        index_row("test", "1", &columns, &values, &spatial, &text, &crs())
            .expect("index update must succeed");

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
        index_row("test", "1", &columns, &wgs, &spatial, &text, &crs()).expect("first row");

        let geometries = row_geometries(&columns, &utm, &crs()).expect("geometries");
        let mut stored = false;
        let err = store_with_geometries("test", "2", &geometries, &spatial, &crs(), || {
            stored = true;
            Ok(())
        })
        .expect_err("the check refuses the second SRID");
        assert!(matches!(err, LiteError::MixedSrid { .. }), "{err:?}");
        assert!(!stored, "a refused row is never stored");
        let err = index_row("test", "2", &columns, &utm, &spatial, &text, &crs())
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
        index_row("test", "1", &columns, &values, &spatial, &text, &crs()).expect("indexes");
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

    #[tokio::test]
    async fn index_row_vectors_indexes_binds_and_deindexes() {
        let state = vector_state().await;
        let values = vec![
            Value::Integer(1),
            Value::Array(vec![
                Value::Float(1.0),
                Value::Float(2.0),
                Value::Float(3.0),
            ]),
        ];

        index_row_vectors(&state, "test", "1", &vector_columns(), &values)
            .await
            .expect("index update must succeed");
        {
            let hnsw = state.hnsw_indices.lock().expect("lock");
            assert_eq!(hnsw.get("test:emb").map(|i| i.live_count()), Some(1));
        }
        assert_eq!(
            state
                .vector_id_map
                .lock()
                .expect("lock")
                .doc_id("test:emb", 0),
            Some("1")
        );

        deindex_row_vectors(&state, "test", "1", &vector_columns())
            .await
            .expect("deindex must succeed");
        let hnsw = state.hnsw_indices.lock().expect("lock");
        assert_eq!(hnsw.get("test:emb").map(|i| i.live_count()), Some(0));
    }

    #[tokio::test]
    async fn index_row_vectors_refuses_a_value_of_the_wrong_width() {
        let state = vector_state().await;
        let values = vec![
            Value::Integer(1),
            Value::Array(vec![Value::Float(1.0), Value::Float(2.0)]),
        ];
        let err = index_row_vectors(&state, "test", "1", &vector_columns(), &values)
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

        index_row("test", "1", &columns, &values, &spatial, &text, &crs())
            .expect("index update must succeed");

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

        index_row("test", "1", &columns, &values, &spatial, &text, &crs())
            .expect("index update must succeed");

        // No indexes should be populated for Int64 columns.
        assert!(spatial.lock().expect("lock").is_empty());
        assert!(
            text.lock().expect("lock").is_empty(),
            "no text index for Int64 columns"
        );
    }
}
