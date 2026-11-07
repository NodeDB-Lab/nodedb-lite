// SPDX-License-Identifier: Apache-2.0

//! Indexed CRUD for strict and columnar collections: combines base-engine
//! writes with secondary-index maintenance (vector, spatial, text, B-tree)
//! and HTAP materialized-view replication.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::nodedb::core::types::NodeDbLite;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    // -- Indexed CRUD for strict/columnar collections --

    /// Insert a row into a strict collection and update secondary indexes:
    /// geometry, vector, and text columns.
    ///
    /// The row's geometries are indexed under the guard of their SRID
    /// check, before the row is stored. A concurrent writer in another SRID
    /// is then refused, never this stored row. A failed store removes the
    /// entries again.
    pub async fn strict_insert(
        &self,
        collection: &str,
        values: &[nodedb_types::value::Value],
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await;
        let result = async {
            let schema = self.strict.schema(collection).ok_or_else(|| {
                NodeDbError::storage(format!("strict collection '{collection}' not found"))
            })?;
            let crs = self.query_engine.crs_context();
            let row_id = crate::engine::index_integration::row_id(&schema.columns, values);
            let geometries =
                crate::engine::index_integration::row_geometries(&schema.columns, values, &crs)?;

            // An entry indexed for a stored key would replace that row's
            // entry, so the duplicate refusal comes first.
            if !geometries.is_empty() {
                self.strict
                    .refuse_stored_key(collection, values)
                    .await
                    .map_err(NodeDbError::storage)?;
            }
            let pending = crate::engine::index_integration::PendingGeometries::index(
                collection,
                &row_id,
                &geometries,
                &self.spatial,
                &crs,
            )?;
            self.strict
                .insert(collection, values)
                .await
                .map_err(NodeDbError::storage)?;
            pending.keep();

            crate::engine::index_integration::index_row_text(
                collection,
                &row_id,
                &schema.columns,
                values,
                &self.fts_state.manager,
            )?;
            crate::engine::index_integration::index_row_vectors(
                &self.vector_state,
                collection,
                &row_id,
                &schema.columns,
                values,
            )
            .await?;

            // Replicate to materialized columnar views (HTAP CDC).
            self.htap
                .replicate_insert(collection, values, &self.columnar);

            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Delete a row from a strict collection and clean up text indexes.
    pub async fn strict_delete(
        &self,
        collection: &str,
        pk: &nodedb_types::value::Value,
    ) -> NodeDbResult<bool> {
        let guard = self.fts_state.admit_mutation().await;
        let result = async {
            let schema = self.strict.schema(collection).ok_or_else(|| {
                NodeDbError::storage(format!("strict collection '{collection}' not found"))
            })?;

            // The same row id the insert indexed the row under.
            let row_id = crate::engine::index_integration::pk_row_id(pk);

            // Remove text and vector index entries before deleting the row.
            crate::engine::index_integration::deindex_row_text(
                collection,
                &row_id,
                &self.fts_state.manager,
            )?;
            crate::engine::index_integration::deindex_row_vectors(
                &self.vector_state,
                collection,
                &row_id,
                &schema.columns,
            )
            .await?;

            // Replicate delete to materialized columnar views (HTAP CDC).
            self.htap.replicate_delete(collection, pk, &self.columnar);

            let deleted = self
                .strict
                .delete(collection, pk)
                .await
                .map_err(NodeDbError::storage)?;
            // The R-tree entries leave once the row is gone, so no entry
            // outlives its row.
            if deleted {
                crate::engine::index_integration::deindex_row_geometries(
                    collection,
                    &row_id,
                    &schema.columns,
                    &self.spatial,
                );
            }
            Ok(deleted)
        }
        .await;
        guard.finish(result)
    }

    /// Insert a row into a columnar collection and update secondary indexes.
    pub async fn columnar_insert(
        &self,
        collection: &str,
        values: &[nodedb_types::value::Value],
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await;
        let result = async {
            let schema = self.columnar.schema(collection).ok_or_else(|| {
                NodeDbError::storage(format!("columnar collection '{collection}' not found"))
            })?;
            let crs = self.query_engine.crs_context();
            let row_id = crate::engine::index_integration::row_id(&schema.columns, values);
            let geometries =
                crate::engine::index_integration::row_geometries(&schema.columns, values, &crs)?;

            // The columnar write is synchronous, so the SRID check, the
            // write and the spatial entries share one spatial guard.
            crate::engine::index_integration::store_with_geometries(
                collection,
                &row_id,
                &geometries,
                &self.spatial,
                &crs,
                || {
                    self.columnar
                        .insert(collection, values, crate::runtime::next_system_ordinal())
                },
            )?;
            crate::engine::index_integration::index_row_text(
                collection,
                &row_id,
                &schema.columns,
                values,
                &self.fts_state.manager,
            )?;
            crate::engine::index_integration::index_row_vectors(
                &self.vector_state,
                collection,
                &row_id,
                &schema.columns,
                values,
            )
            .await?;

            // Spatial profile: compute geohash for Point geometries and store
            // in the text index for prefix-based proximity queries.
            crate::engine::index_integration::index_geohash(
                collection,
                &row_id,
                &schema,
                self.columnar.profile(collection).as_ref(),
                values,
                &self.fts_state.manager,
                &crs,
            )?;
            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Apply a CRDT field-level update to a strict collection row.
    ///
    /// Used during sync: a remote delta specifies field changes for a row.
    /// This reads the current tuple, patches the fields, and writes back.
    pub async fn strict_crdt_patch(
        &self,
        collection: &str,
        pk: &nodedb_types::value::Value,
        field_updates: &std::collections::HashMap<String, nodedb_types::value::Value>,
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await;
        let result = async {
            let schema = self.strict.schema(collection).ok_or_else(|| {
                NodeDbError::storage(format!("strict collection '{collection}' not found"))
            })?;

            // Read existing tuple.
            let existing = self
                .strict
                .get(collection, pk)
                .await
                .map_err(NodeDbError::storage)?
                .ok_or_else(|| NodeDbError::storage("row not found for CRDT patch"))?;

            // Re-encode as tuple bytes for the adapter.
            let encoder = nodedb_strict::TupleEncoder::new(&schema);
            let tuple_bytes = encoder
                .encode(&existing)
                .map_err(|e| NodeDbError::storage(e.to_string()))?;

            // Apply the CRDT patch.
            let patched = crate::engine::strict::crdt_adapter::apply_crdt_set(
                &tuple_bytes,
                &schema,
                field_updates,
            )
            .map_err(NodeDbError::storage)?;

            // Decode patched tuple back to values and update.
            let decoder = nodedb_strict::TupleDecoder::new(&schema);
            let new_values = decoder
                .extract_all(&patched)
                .map_err(|e| NodeDbError::storage(e.to_string()))?;

            // Write back via the standard update path.
            self.strict
                .update_by_values(collection, pk, &new_values)
                .await
                .map_err(NodeDbError::storage)?;

            // Re-index the patched row's text so no pre-patch term keeps matching.
            crate::engine::index_integration::index_row_text(
                collection,
                &crate::engine::index_integration::row_id(&schema.columns, &new_values),
                &schema.columns,
                &new_values,
                &self.fts_state.manager,
            )?;

            Ok(())
        }
        .await;
        guard.finish(result)
    }
}
