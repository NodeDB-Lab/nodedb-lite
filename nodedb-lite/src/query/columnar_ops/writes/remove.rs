// SPDX-License-Identifier: Apache-2.0
//! Columnar row deletes with every entry derived from the rows.
//!
//! A row write indexes its GEOMETRY columns into the R-tree, its VECTOR
//! columns into HNSW, and its text into the text index. A delete removes
//! all three. The rows, their R-tree source rows and their vector sources
//! commit in one batch. The live R-tree and HNSW change once it commits.

use std::collections::BTreeMap;

use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::manager::TextStamp;
use crate::engine::index_integration::deindex_row_text;
use crate::engine::spatial::prepared::{PreparedSpatialMutation, SpatialStep};
use crate::engine::spatial::row_steps::{RowWrite, row_steps};
use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::prepared_source::{
    PreparedVectorGroup, VectorSourceMutation, index_configured,
};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

/// The primary key of `row`, as [`delete_rows`] takes it: the one key value,
/// or a `Value::Array` of every component of a composite key in schema order.
pub(crate) fn row_key(columns: &[ColumnDef], row: &[Value]) -> Value {
    let mut components: Vec<Value> = columns
        .iter()
        .zip(row)
        .filter(|(col, _)| col.primary_key)
        .map(|(_, value)| value.clone())
        .collect();
    match components.len() {
        1 => components.pop().unwrap_or(Value::Null),
        _ => Value::Array(components),
    }
}

/// One row a delete ended: its storage id, its image, and the ordinal it
/// ends at.
pub(crate) struct EndedRow<'a> {
    pub(crate) id: &'a str,
    pub(crate) values: &'a [Value],
    pub(crate) ordinal: i64,
}

/// The R-tree entries and vector nodes a set of ended columnar rows leaves
/// behind, staged for the rows' own batch.
#[derive(Default)]
pub(crate) struct RowRemovals {
    /// The removal step of every GEOMETRY column of every ended row.
    pub(crate) spatial: Vec<SpatialStep>,
    /// The node delete of every ended row, per configured vector index.
    pub(crate) vectors: BTreeMap<VectorIndexKey, Vec<VectorSourceMutation>>,
    /// The highest ordinal of the ended rows. The R-tree changes stamp it.
    pub(crate) ordinal: i64,
}

impl RowRemovals {
    /// The removals of `ended` rows of `collection`, whose schema columns
    /// are `columns`.
    ///
    /// Each GEOMETRY column stages a removal step. Each non-NULL VECTOR
    /// value of a configured index stages a node delete at the row's
    /// ordinal. An index that was never configured holds no node to delete.
    pub(crate) async fn of<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        columns: &[ColumnDef],
        ended: &[EndedRow<'_>],
    ) -> Result<Self, LiteError> {
        let mut removals = Self::default();
        let crs = engine.crs_context();
        let mut configured: BTreeMap<VectorIndexKey, bool> = BTreeMap::new();
        for row in ended {
            removals.ordinal = removals.ordinal.max(row.ordinal);
            removals.spatial.extend(row_steps(
                RowWrite {
                    collection,
                    columns,
                    before: Some((row.id, row.values)),
                    after: None,
                },
                &crs,
            )?);
            for (col, value) in columns.iter().zip(row.values) {
                if !matches!(col.column_type, ColumnType::Vector(_)) || value.is_null() {
                    continue;
                }
                let key = VectorIndexKey::new(collection, &col.name);
                let indexed = match configured.get(&key) {
                    Some(indexed) => *indexed,
                    None => {
                        let indexed = index_configured(&*engine.vector_state, &key).await?;
                        configured.insert(key.clone(), indexed);
                        indexed
                    }
                };
                if indexed {
                    removals
                        .vectors
                        .entry(key)
                        .or_default()
                        .push(VectorSourceMutation::Delete {
                            document_id: row.id.to_owned(),
                            ordinal: row.ordinal,
                        });
                }
            }
        }
        Ok(removals)
    }

    /// Whether the rows left no R-tree entry and no vector node.
    pub(crate) fn is_empty(&self) -> bool {
        self.spatial.is_empty() && self.vectors.is_empty()
    }

    /// Add the removals of `other`, after these.
    pub(crate) fn extend(&mut self, other: Self) {
        self.ordinal = self.ordinal.max(other.ordinal);
        self.spatial.extend(other.spatial);
        for (key, mutations) in other.vectors {
            self.vectors.entry(key).or_default().extend(mutations);
        }
    }

    /// Stage every vector node delete into `group`, one source per index.
    pub(crate) async fn stage_vectors<S: StorageEngine>(
        vectors: BTreeMap<VectorIndexKey, Vec<VectorSourceMutation>>,
        group: &mut PreparedVectorGroup<S>,
    ) -> Result<(), LiteError> {
        for (key, mutations) in vectors {
            group.push(key, mutations, false).await?;
        }
        Ok(())
    }
}

/// End the current row of each primary key in `keys` at `stamp`, with its
/// R-tree entries, its vector nodes and its text entries, under `permit`.
///
/// A key is one primary-key value, or a `Value::Array` of every component of
/// a composite key in schema order. A key with no current row ends nothing.
/// The caller draws `stamp` under `permit`, and the batch publishes it. The
/// text entries leave after the batch commits.
///
/// Returns how many rows ended. Fails with `BadRequest` on a timeseries
/// collection, which is append-only.
pub(crate) async fn delete_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    keys: &[Value],
    stamp: i64,
) -> Result<usize, LiteError> {
    let schema = engine
        .columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;

    let mut prepared = engine.columnar.prepare_mutation(collection).await?;
    let ended = prepared
        .delete_keys(engine.storage.as_ref(), collection, keys, stamp)
        .await?;
    let ids = ended
        .iter()
        .map(|row| prepared.storage_id_for_row(collection, row))
        .collect::<Result<Vec<_>, _>>()?;
    let rows: Vec<EndedRow<'_>> = ids
        .iter()
        .zip(&ended)
        .map(|(id, values)| EndedRow {
            id,
            values,
            ordinal: stamp,
        })
        .collect();
    let removals = RowRemovals::of(engine, collection, &schema.columns, &rows).await?;

    // The R-tree entries leave once the rows' batch commits, so no entry
    // outlives its row.
    let mut spatial = PreparedSpatialMutation::new(engine.spatial_handles(), stamp);
    spatial.stage(removals.spatial)?;
    let _index_lease = prepared.retain_lease();

    // The rows and the removal of their vector nodes commit in one batch.
    let mut vectors = PreparedVectorGroup::begin(&engine.vector_state).await;
    RowRemovals::stage_vectors(removals.vectors, &mut vectors).await?;
    let (vector_writes, vector_sources, vector_lease) = vectors.into_parts();

    let source = engine
        .columnar
        .prepare_source_commit(collection, prepared, &[], vector_writes)
        .await?;
    let mut writes = source.writes;
    writes.extend(spatial.take_writes()?);
    OwnedPreparedSource {
        storage: source.storage,
        registry: source.registry,
        writes,
        publication: ((source.publication, vector_sources), spatial),
        #[cfg(not(target_arch = "wasm32"))]
        queues: source.queues,
        guards: vec![Box::new(source.lease), Box::new(vector_lease)],
    }
    .execute_admitted(permit)
    .await?;

    // Columnar text keeps no history: its ended text lives until the purge.
    let text = TextStamp::transient(stamp);
    for id in &ids {
        deindex_row_text(collection, id, &engine.fts_state.manager, text)?;
    }
    Ok(ended.len())
}
