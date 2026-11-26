// SPDX-License-Identifier: Apache-2.0

//! Indexed CRUD for strict and columnar collections: combines base-engine
//! writes with secondary-index maintenance (vector, spatial, text, B-tree)
//! and HTAP materialized-view replication.

use std::sync::Arc;

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::strict::crud::duplicate_primary_key;
use crate::engine::strict::prepared::{PreparedStrictUnit, StrictPutMode};
use crate::nodedb::core::types::NodeDbLite;
use crate::query::document_ops::unit::{StrictCommitLocks, StrictVectorWrites, commit_strict_unit};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    // -- Indexed CRUD for strict/columnar collections --

    /// Insert a row into a strict collection and update secondary indexes:
    /// geometry, vector, and text columns.
    ///
    /// The row, its history, its index entries, its derived text and its
    /// VECTOR column sources commit in one storage batch.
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
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let schema = self.strict.schema(collection).ok_or_else(|| {
                NodeDbError::storage(format!("strict collection '{collection}' not found"))
            })?;
            let crs = self.query_engine.crs_context();
            let row_id = self
                .strict
                .storage_id_for_row(collection, values)
                .map_err(NodeDbError::storage)?;
            let geometries =
                crate::engine::index_integration::row_geometries(&schema.columns, values, &crs)?;
            let engine = &self.query_engine;
            let locks =
                StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Rows).await?;
            let mut source = PreparedStrictUnit::begin(Arc::clone(&self.strict), collection)?;

            // An entry indexed for a stored key would replace that row's
            // entry, so the duplicate refusal comes first.
            let key = source.key_from_row(values).map_err(NodeDbError::storage)?;
            if source
                .read(&key)
                .await
                .map_err(NodeDbError::storage)?
                .is_some()
            {
                return Err(NodeDbError::storage(duplicate_primary_key(collection)));
            }
            let pending = crate::engine::index_integration::PendingGeometries::index(
                collection,
                &row_id,
                &geometries,
                &self.spatial,
                &crs,
            )?;
            source
                .put(values, StrictPutMode::Insert { if_absent: false })
                .await
                .map_err(NodeDbError::storage)?;
            commit_strict_unit(
                engine,
                guard.permit(),
                collection,
                source,
                locks,
                StrictVectorWrites::Rows,
            )
            .await?;
            pending.keep();

            // Replicate to materialized columnar views (HTAP CDC).
            self.htap
                .replicate_insert(collection, values, &self.columnar)
                .await?;

            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Delete a row from a strict collection and clean up its indexes.
    ///
    /// The row, its history end, its index entries, its derived text and its
    /// VECTOR column sources commit in one storage batch.
    pub async fn strict_delete(
        &self,
        collection: &str,
        pk: &nodedb_types::value::Value,
    ) -> NodeDbResult<bool> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let schema = self.strict.schema(collection).ok_or_else(|| {
                NodeDbError::storage(format!("strict collection '{collection}' not found"))
            })?;

            // The same row id the insert indexed the row under.
            let row_id = self
                .strict
                .storage_id_for_key(collection, pk)
                .map_err(NodeDbError::storage)?;
            let engine = &self.query_engine;
            let locks =
                StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Rows).await?;
            let mut source = PreparedStrictUnit::begin(Arc::clone(&self.strict), collection)?;
            let key = source.key_from_value(pk).map_err(NodeDbError::storage)?;
            let deleted = source
                .delete(&key)
                .await
                .map_err(NodeDbError::storage)?
                .is_some();
            commit_strict_unit(
                engine,
                guard.permit(),
                collection,
                source,
                locks,
                StrictVectorWrites::Rows,
            )
            .await?;

            // Replicate delete to materialized columnar views (HTAP CDC).
            self.htap
                .replicate_delete(collection, pk, &self.columnar)
                .await?;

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
        let guard = self.fts_state.admit_mutation().await?;
        let registration = self.fts_state.commits.register()?;
        let columnar = std::sync::Arc::clone(&self.columnar);
        let storage = std::sync::Arc::clone(&self.storage);
        let spatial = std::sync::Arc::clone(&self.spatial);
        let fts_state = std::sync::Arc::clone(&self.fts_state);
        let vector_state = std::sync::Arc::clone(&self.vector_state);
        let crs = self.query_engine.crs_context();
        let collection = collection.to_string();
        let values = values.to_vec();
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _registration = registration;
            let result: NodeDbResult<()> = async move {
                let schema = columnar.schema(&collection)?.ok_or_else(|| {
                    NodeDbError::storage(format!("columnar collection '{collection}' not found"))
                })?;
                // The row id is keyed by the schema of the candidate the
                // write lands in, read under the same collection lease.
                let mut prepared = columnar.prepare_mutation(&collection).await?;
                let row_id = prepared.storage_id_for_row(&collection, &values)?;
                let mut before = None;
                prepared
                    .upsert_with(storage.as_ref(), &collection, &values, None, |stored| {
                        before = stored.map(<[nodedb_types::Value]>::to_vec);
                        Ok(values.clone())
                    })
                    .await?;
                let before =
                    before.unwrap_or_else(|| vec![nodedb_types::Value::Null; schema.columns.len()]);
                let pending = crate::engine::spatial::row_patch::PendingGeometryPatch::index(
                    &collection,
                    &row_id,
                    &schema.columns,
                    &before,
                    &values,
                    &spatial,
                    crs.fork(),
                )?;
                let _index_lease = prepared.retain_lease();
                // The row and its vector columns commit in one batch.
                let mut vectors =
                    crate::engine::vector::prepared_source::PreparedVectorGroup::begin(
                        &vector_state,
                    )
                    .await;
                crate::engine::index_integration::stage_row_vectors(
                    &mut vectors,
                    &collection,
                    &row_id,
                    &schema.columns,
                    &values,
                )
                .await?;
                let (vector_writes, vector_sources, vector_lease) = vectors.into_parts();
                let source = columnar
                    .prepare_source_commit(
                        &collection,
                        prepared,
                        std::slice::from_ref(&values),
                        vector_writes,
                    )
                    .await?;
                crate::storage::source_commit::OwnedPreparedSource {
                    storage: source.storage,
                    registry: source.registry,
                    writes: source.writes,
                    publication: (source.publication, vector_sources),
                    #[cfg(not(target_arch = "wasm32"))]
                    queues: source.queues,
                    guards: vec![Box::new(source.lease), Box::new(vector_lease)],
                }
                .execute()
                .await?;
                pending.keep();
                crate::engine::index_integration::index_row_text(
                    &collection,
                    &row_id,
                    &schema.columns,
                    &values,
                    &fts_state.manager,
                )?;
                crate::engine::index_integration::index_geohash(
                    &collection,
                    &row_id,
                    &schema,
                    columnar.profile(&collection)?.as_ref(),
                    &values,
                    &fts_state.manager,
                    &crs,
                )?;
                Ok(())
            }
            .await;
            let _ = send.send(guard.finish(result));
        });
        receive.await.map_err(|error| NodeDbError::storage(format!("columnar indexed write task ended without its result: {error}. Close and reopen before writing")))?
    }

    /// Apply a CRDT field-level update to a strict collection row.
    ///
    /// Used during sync: a remote delta specifies field changes for a row.
    /// This reads the current tuple, patches the fields, and writes back.
    /// The row, its index entries, its derived text and its VECTOR column
    /// sources commit in one storage batch.
    pub async fn strict_crdt_patch(
        &self,
        collection: &str,
        pk: &nodedb_types::value::Value,
        field_updates: &std::collections::HashMap<String, nodedb_types::value::Value>,
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let schema = self.strict.schema(collection).ok_or_else(|| {
                NodeDbError::storage(format!("strict collection '{collection}' not found"))
            })?;
            let engine = &self.query_engine;
            let locks =
                StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Rows).await?;
            let mut source = PreparedStrictUnit::begin(Arc::clone(&self.strict), collection)?;

            // Read existing tuple.
            let old_key = source.key_from_value(pk).map_err(NodeDbError::storage)?;
            let existing = source
                .read(&old_key)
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

            // Decode patched tuple back to values.
            let decoder = nodedb_strict::TupleDecoder::new(&schema);
            let new_values = decoder
                .extract_all(&patched)
                .map_err(|e| NodeDbError::storage(e.to_string()))?;

            // A changed geometry is indexed under the guard of its SRID check
            // before the row is stored, as a strict insert indexes its own.
            let row_id = self
                .strict
                .storage_id_for_row(collection, &new_values)
                .map_err(NodeDbError::storage)?;
            let new_key = source
                .key_from_row(&new_values)
                .map_err(NodeDbError::storage)?;
            // A patch that changes the primary key moves the row to its new key.
            if new_key != old_key
                && source
                    .read(&new_key)
                    .await
                    .map_err(NodeDbError::storage)?
                    .is_some()
            {
                return Err(NodeDbError::storage(duplicate_primary_key(collection)));
            }
            let pending = crate::engine::spatial::row_patch::PendingGeometryPatch::index(
                collection,
                &row_id,
                &schema.columns,
                &existing,
                &new_values,
                &self.spatial,
                self.query_engine.crs_context(),
            )?;
            if new_key == old_key {
                source
                    .put(&new_values, StrictPutMode::Update)
                    .await
                    .map_err(NodeDbError::storage)?;
            } else {
                source
                    .delete(&old_key)
                    .await
                    .map_err(NodeDbError::storage)?;
                source
                    .put(&new_values, StrictPutMode::Insert { if_absent: false })
                    .await
                    .map_err(NodeDbError::storage)?;
            }
            commit_strict_unit(
                engine,
                guard.permit(),
                collection,
                source,
                locks,
                StrictVectorWrites::Rows,
            )
            .await?;
            pending.keep();
            Ok(())
        }
        .await;
        guard.finish(result)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_types::BoundingBox;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::geometry::{Geometry, SridGeometry};
    use nodedb_types::value::Value;

    use crate::{NodeDbLite, PagedbStorageMem};

    fn point(x: f64, y: f64) -> Value {
        Value::Geometry(SridGeometry::wgs84(Geometry::point(x, y)))
    }

    fn hits(db: &NodeDbLite<PagedbStorageMem>, x: f64, y: f64) -> Vec<String> {
        let spatial = db.spatial.lock().expect("spatial lock");
        let bbox = BoundingBox::new(x - 1.0, y - 1.0, x + 1.0, y + 1.0);
        spatial
            .search("places", "loc", &bbox)
            .into_iter()
            .filter_map(|e| spatial.doc_id_for_entry(e.id).map(str::to_string))
            .collect()
    }

    /// A CRDT patch that moves a row's geometry moves its R-tree entry, and
    /// one that clears the geometry removes the entry.
    #[tokio::test]
    async fn a_patch_that_moves_a_geometry_reindexes_it() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open(storage).await.expect("open");
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("loc", ColumnType::Geometry),
        ])
        .expect("schema");
        db.strict
            .create_collection("places", schema)
            .await
            .expect("create");
        db.strict_insert("places", &[Value::Integer(1), point(10.0, 20.0)])
            .await
            .expect("insert");
        let storage_id = db
            .strict
            .storage_id_for_key("places", &Value::Integer(1))
            .expect("canonical identity");
        assert_eq!(hits(&db, 10.0, 20.0), vec![storage_id.clone()]);

        let moved = HashMap::from([("loc".to_string(), point(50.0, 60.0))]);
        db.strict_crdt_patch("places", &Value::Integer(1), &moved)
            .await
            .expect("patch");
        assert!(hits(&db, 10.0, 20.0).is_empty(), "the old entry is gone");
        assert_eq!(hits(&db, 50.0, 60.0), vec![storage_id]);

        let cleared = HashMap::from([("loc".to_string(), Value::Null)]);
        db.strict_crdt_patch("places", &Value::Integer(1), &cleared)
            .await
            .expect("clear");
        assert!(
            hits(&db, 50.0, 60.0).is_empty(),
            "a cleared geometry has no entry"
        );
    }
}
