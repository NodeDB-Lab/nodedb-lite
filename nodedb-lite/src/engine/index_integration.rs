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
//! disagree during ordinary indexed writes. Strict inserts use
//! `PendingGeometries`. Columnar writes use a prepared source candidate
//! and `PendingGeometryPatch` inside owned work. Text and vector columns follow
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
use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::VectorState;
use crate::engine::vector::nodes::{encode_sidecar, upsert_node};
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
#[cfg(test)]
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
    let Some(hash) = geohash_text(schema, profile, values, crs)? else {
        return Ok(());
    };
    fts.lock_or_recover()
        .index_field(collection, "_geohash", row_id, &hash)
}

pub(crate) fn geohash_text(
    schema: &nodedb_types::columnar::ColumnarSchema,
    profile: Option<&nodedb_types::columnar::ColumnarProfile>,
    values: &[Value],
    crs: &CrsContext<'_>,
) -> Result<Option<String>, LiteError> {
    let Some(profile) = profile else {
        return Ok(None);
    };
    let Some((_, geom)) =
        crate::engine::columnar::spatial_profile::extract_geometry(schema, profile, values, crs)?
    else {
        return Ok(None);
    };
    crate::engine::columnar::spatial_profile::compute_geohash(&geom, crs)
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

/// A public display label from primary-key values in schema order.
/// Native index identities use the engine's complete encoded key instead.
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

/// Index a row's VECTOR columns into their exact HNSW scopes and bind each node to `row_id`, replacing the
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
        let index_key = VectorIndexKey::new(collection, &col.name);
        let config = crate::engine::vector::durable::config_for_write(
            vector_state,
            &index_key,
            vector.len(),
        )
        .await?;
        let ops = [
            config.put_op(&index_key)?,
            crate::engine::vector::durable::put_op(&index_key, row_id, &vector)?,
        ];
        vector_state.storage.batch_write(&ops).await?;
        config.publish(vector_state, &index_key);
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
        let index_key = VectorIndexKey::new(collection, &col.name);
        crate::engine::vector::durable::remove_with_config(vector_state, &index_key, row_id)
            .await?;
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
#[path = "index_integration_tests.rs"]
mod tests;
