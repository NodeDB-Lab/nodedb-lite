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
//! and `PendingGeometryPatch` inside owned work. A columnar write's text
//! columns follow the write through `index_row_text`. A strict write commits
//! its derived text in the row's own batch. A columnar write stages its vector
//! columns with `stage_row_vectors` into the row's own commit. A strict write
//! stages them with `stage_row_vector_change` into the row's own commit.
//! Each vector index is loaded back first when eviction dropped it.

use std::collections::HashMap;
use std::sync::Mutex;

use nodedb_crs::CrsContext;
use nodedb_types::columnar::ColumnType;
use nodedb_types::geometry::SridGeometry;
use nodedb_types::value::Value;

use crate::engine::fts::FtsCollectionManager;
use crate::engine::fts::manager::TextStamp;
use crate::engine::spatial::SpatialIndexManager;
pub(crate) use crate::engine::vector::prepared_source::{
    RowVectorChange, has_vector_column, stage_row_vector_change, stage_row_vectors,
};
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;

/// Index a row from a strict or columnar collection into its spatial and
/// text indexes: GEOMETRY → R-tree, STRING → text/BM25 (see
/// [`index_row_text`]). VECTOR columns go through [`stage_row_vectors`].
///
/// The R-tree entries and the text stamp `ordinal`, the system-time ordinal
/// of the row write. The ended text lives until the version purge.
///
/// Fails with `MixedSrid` or `DataException` as `row_geometries` and
/// `index_geometries` do. Every geometry column is checked before any
/// index changes.
pub fn index_row(
    row: IndexedRow<'_>,
    spatial: &Mutex<SpatialIndexManager>,
    fts: &Mutex<FtsCollectionManager>,
    crs: &CrsContext<'_>,
    ordinal: i64,
) -> Result<(), LiteError> {
    let IndexedRow {
        collection,
        row_id,
        columns,
        values,
    } = row;
    let geometries = row_geometries(columns, values, crs)?;
    if !geometries.is_empty() {
        index_geometries(
            collection,
            row_id,
            &geometries,
            &mut spatial.lock_or_recover(),
            crs,
            ordinal,
        )?;
    }
    index_row_text(
        collection,
        row_id,
        columns,
        values,
        fts,
        TextStamp::transient(ordinal),
    )
}

/// One row of a strict or columnar collection, as its indexes key it.
#[derive(Clone, Copy)]
pub struct IndexedRow<'a> {
    /// The collection name, the index key.
    pub collection: &'a str,
    /// The row's text-index id ([`row_id`]).
    pub row_id: &'a str,
    /// The column definitions from the schema.
    pub columns: &'a [nodedb_types::columnar::ColumnDef],
    /// The row's values in schema order.
    pub values: &'a [Value],
}

/// Index `geometries` of the row `row_id` under one held spatial guard.
///
/// Fails with `MixedSrid` for a geometry in another SRID than its field's
/// index. Every geometry is checked before any index changes, so a refusal
/// changes no index. Every entry stamps `ordinal`.
pub(crate) fn index_geometries(
    collection: &str,
    row_id: &str,
    geometries: &[(&str, SridGeometry)],
    spatial: &mut SpatialIndexManager,
    crs: &CrsContext<'_>,
    ordinal: i64,
) -> Result<(), LiteError> {
    for (field, geom) in geometries.iter().filter(|(_, g)| !g.is_empty()) {
        spatial.check_srid(collection, field, geom.srid)?;
    }
    for (field, geom) in geometries {
        spatial.index_document(collection, field, row_id, geom, crs, ordinal)?;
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
    ordinal: i64,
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
    index_geometries(collection, row_id, geometries, &mut spatial, crs, ordinal)?;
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
    /// The ordinal the entries start at. A removal at it keeps no history.
    ordinal: i64,
}

impl<'a> PendingGeometries<'a> {
    /// Index `geometries` of the row `row_id` ahead of its write, as
    /// [`index_geometries`] does. The SRID check and the entries take one
    /// guard, so every later writer sees the entries.
    ///
    /// The caller must hold the row's primary key absent, so no stored row
    /// owns an entry the index replaces. The entries stamp `ordinal`, the
    /// row write's system-time ordinal.
    pub(crate) fn index(
        collection: &'a str,
        row_id: &'a str,
        geometries: &[(&'a str, SridGeometry)],
        spatial: &'a Mutex<SpatialIndexManager>,
        crs: &CrsContext<'_>,
        ordinal: i64,
    ) -> Result<Self, LiteError> {
        if !geometries.is_empty() {
            index_geometries(
                collection,
                row_id,
                geometries,
                &mut spatial.lock_or_recover(),
                crs,
                ordinal,
            )?;
        }
        Ok(Self {
            spatial,
            collection,
            row_id,
            fields: geometries.iter().map(|(field, _)| *field).collect(),
            ordinal,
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
            spatial.remove_document(self.collection, field, self.row_id, self.ordinal);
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
/// held before. A column that is NULL or empty stops matching. The write runs
/// at `stamp`.
///
/// Shares [`FtsCollectionManager::index_document_fields_at`] with schemaless
/// documents, so a strict row and a document are searched the same way.
pub(crate) fn index_row_text(
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
    values: &[Value],
    fts: &Mutex<FtsCollectionManager>,
    stamp: TextStamp,
) -> Result<(), LiteError> {
    let text_columns = row_text_fields(columns, values);
    fts.lock_or_recover()
        .index_document_fields_at(collection, row_id, &text_columns, stamp)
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

/// One columnar row whose geohash [`index_geohash`] indexes.
#[derive(Clone, Copy)]
pub(crate) struct GeohashRow<'a> {
    pub(crate) collection: &'a str,
    pub(crate) row_id: &'a str,
    pub(crate) schema: &'a nodedb_types::columnar::ColumnarSchema,
    pub(crate) profile: Option<&'a nodedb_types::columnar::ColumnarProfile>,
    /// The row's values in schema order.
    pub(crate) values: &'a [Value],
}

/// Index a spatial-profile columnar row's Point geometry as a geohash in
/// the `"{collection}:_geohash"` text index, for prefix proximity queries,
/// as a write at `stamp`. A row with no geographic Point geometry, or a
/// collection with no spatial profile, indexes nothing.
///
/// Fails with `DataException` for an SRID `crs` does not define.
pub(crate) fn index_geohash(
    row: GeohashRow<'_>,
    fts: &Mutex<FtsCollectionManager>,
    crs: &CrsContext<'_>,
    stamp: TextStamp,
) -> Result<(), LiteError> {
    let Some(hash) = geohash_text(row.schema, row.profile, row.values, crs)? else {
        return Ok(());
    };
    fts.lock_or_recover()
        .index_field_at(row.collection, "_geohash", row.row_id, &hash, stamp)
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

/// Remove a row from every text index of its collection, as a write at `stamp`.
///
/// R-tree spatial removal requires the original geometry (uses
/// `SpatialIndexManager.remove_document` directly). HNSW uses soft-delete
/// (tombstone) which doesn't need the original vector — call
/// `HnswIndex.delete(node_id)` directly when the node ID is known.
pub(crate) fn deindex_row_text(
    collection: &str,
    row_id: &str,
    fts: &Mutex<FtsCollectionManager>,
    stamp: TextStamp,
) -> Result<(), LiteError> {
    fts.lock_or_recover()
        .remove_document_fields_at(collection, row_id, stamp)
}

/// Remove the R-tree entry of every GEOMETRY column of the row `row_id`.
/// Each entry ends at `ordinal`, the system-time ordinal of the delete.
pub(crate) fn deindex_row_geometries(
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
    spatial: &Mutex<SpatialIndexManager>,
    ordinal: i64,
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
        spatial.remove_document(collection, &col.name, row_id, ordinal);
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

#[cfg(test)]
#[path = "index_integration_tests.rs"]
mod tests;
