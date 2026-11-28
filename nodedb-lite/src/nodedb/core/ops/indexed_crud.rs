// SPDX-License-Identifier: Apache-2.0

//! Indexed CRUD for strict and columnar collections: combines base-engine
//! writes with secondary-index maintenance (vector, spatial, text, B-tree)
//! and HTAP materialized-view replication.

use std::sync::Arc;

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::fts::manager::TextStamp;
use crate::engine::index_integration::GeohashRow;
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::spatial::row_steps::{RowWrite, row_steps};
use crate::engine::strict::crud::duplicate_primary_key;
use crate::engine::strict::prepared::{PreparedStrictUnit, StrictPutMode};
use crate::error::LiteError;
use crate::nodedb::core::types::NodeDbLite;
use crate::query::document_ops::unit::{StrictCommitLocks, StrictVectorWrites, commit_strict_unit};
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    // -- Indexed CRUD for strict/columnar collections --

    /// Insert a row into a strict collection and update secondary indexes:
    /// geometry, vector, and text columns.
    ///
    /// The row, its history, its index entries, its derived text and its
    /// VECTOR column sources commit in one storage batch.
    ///
    /// The row's geometries are checked against their fields' trees before
    /// the batch, under the write admission. Their source rows commit in the
    /// row's batch, and the R-tree takes them once the batch commits. A
    /// failed batch leaves the R-tree unchanged.
    pub async fn strict_insert(
        &self,
        collection: &str,
        values: &[nodedb_types::value::Value],
    ) -> NodeDbResult<()> {
        crate::nodedb::collection::check_user_collection(collection)?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let schema = self
                .strict
                .schema(collection)
                .ok_or_else(|| NodeDbError::collection_not_found(collection))?;
            let crs = self.query_engine.crs_context();
            let row_id = self.strict.storage_id_for_row(collection, values)?;
            let steps = row_steps(
                RowWrite {
                    collection,
                    columns: &schema.columns,
                    before: None,
                    after: Some((row_id.as_str(), values)),
                },
                &crs,
            )?;
            let engine = &self.query_engine;
            let locks =
                StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Rows).await?;
            let mut source = PreparedStrictUnit::begin(
                Arc::clone(&self.strict),
                guard.ordinal_admission(),
                collection,
            )?;

            // An entry staged for a stored key replaces that row's
            // entry, so the duplicate refusal comes first.
            let key = source.key_from_row(values)?;
            if source.read(&key).await?.is_some() {
                return Err(NodeDbError::from(duplicate_primary_key(collection)));
            }
            let mut spatial = PreparedSpatialMutation::new(
                engine.spatial_handles(),
                next_system_ordinal(guard.ordinal_admission()),
            );
            spatial.stage(steps)?;
            source
                .put(values, StrictPutMode::Insert { if_absent: false })
                .await?;
            commit_strict_unit(
                engine,
                guard.permit(),
                collection,
                source,
                locks.with_spatial(spatial),
                StrictVectorWrites::Rows,
            )
            .await?;

            // Replicate to materialized columnar views (HTAP CDC).
            self.htap
                .replicate_insert(guard.permit(), collection, values, &self.columnar)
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
        crate::nodedb::collection::check_user_collection(collection)?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let schema = self
                .strict
                .schema(collection)
                .ok_or_else(|| NodeDbError::collection_not_found(collection))?;

            // The same row id the insert indexed the row under.
            let row_id = self.strict.storage_id_for_key(collection, pk)?;
            let engine = &self.query_engine;
            let locks =
                StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Rows).await?;
            let mut source = PreparedStrictUnit::begin(
                Arc::clone(&self.strict),
                guard.ordinal_admission(),
                collection,
            )?;
            let key = source.key_from_value(pk)?;
            let deleted = source.delete(&key).await?.is_some();
            // The R-tree entries leave once the row's batch commits, so no
            // entry outlives its row.
            let mut spatial = PreparedSpatialMutation::new(
                engine.spatial_handles(),
                next_system_ordinal(guard.ordinal_admission()),
            );
            if deleted {
                spatial.stage(row_steps(
                    RowWrite {
                        collection,
                        columns: &schema.columns,
                        before: Some((row_id.as_str(), &[][..])),
                        after: None,
                    },
                    &engine.crs_context(),
                )?)?;
            }
            commit_strict_unit(
                engine,
                guard.permit(),
                collection,
                source,
                locks.with_spatial(spatial),
                StrictVectorWrites::Rows,
            )
            .await?;

            // Replicate delete to materialized columnar views (HTAP CDC).
            self.htap
                .replicate_delete(guard.permit(), collection, pk, &self.columnar)
                .await?;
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
        crate::nodedb::collection::check_user_collection(collection)?;
        let guard = self.fts_state.admit_mutation().await?;
        // The row and its spatial entries stamp one ordinal, drawn under
        // the admission the spawned write carries.
        let ordinal = crate::runtime::next_system_ordinal(guard.ordinal_admission());
        let stamp = crate::engine::fts::ordinal_admission::SystemStamp::At(ordinal);
        let registration = self.fts_state.commits.register()?;
        let columnar = std::sync::Arc::clone(&self.columnar);
        let storage = std::sync::Arc::clone(&self.storage);
        let spatial = self.query_engine.spatial_handles();
        let fts_state = std::sync::Arc::clone(&self.fts_state);
        let vector_state = std::sync::Arc::clone(&self.vector_state);
        let crs = self.query_engine.crs_context();
        let collection = collection.to_string();
        let values = values.to_vec();
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _registration = registration;
            // The batch publishes the row's ordinal under the admission the task carries.
            let permit = guard.permit().clone();
            let result: NodeDbResult<()> = async move {
                let schema = columnar
                    .schema(&collection)?
                    .ok_or_else(|| NodeDbError::collection_not_found(&collection))?;
                // The row id is keyed by the schema of the candidate the
                // write lands in, read under the same collection lease.
                let mut prepared = columnar.prepare_mutation(&collection).await?;
                let row_id = prepared.storage_id_for_row(&collection, &values)?;
                let mut before = None;
                prepared
                    .upsert_with(storage.as_ref(), &collection, &values, stamp, |stored| {
                        before = stored.map(<[nodedb_types::Value]>::to_vec);
                        Ok(values.clone())
                    })
                    .await?;
                // The R-tree takes the row's geometries once its batch commits.
                let mut spatial = PreparedSpatialMutation::new(spatial, ordinal);
                spatial.stage(row_steps(
                    RowWrite {
                        collection: &collection,
                        columns: &schema.columns,
                        before: before.as_deref().map(|row| (row_id.as_str(), row)),
                        after: Some((row_id.as_str(), values.as_slice())),
                    },
                    &crs,
                )?)?;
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
                    ordinal,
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
                let mut writes = source.writes;
                writes.extend(spatial.take_writes()?);
                crate::storage::source_commit::OwnedPreparedSource {
                    storage: source.storage,
                    registry: source.registry,
                    writes,
                    publication: ((source.publication, vector_sources), spatial),
                    #[cfg(not(target_arch = "wasm32"))]
                    queues: source.queues,
                    guards: vec![Box::new(source.lease), Box::new(vector_lease)],
                }
                .execute_admitted(&permit)
                .await?;
                // Columnar text keeps no history: its ended text lives until the purge.
                let text = TextStamp::transient(ordinal);
                crate::engine::index_integration::index_row_text(
                    &collection,
                    &row_id,
                    &schema.columns,
                    &values,
                    &fts_state.manager,
                    text,
                )?;
                let profile = columnar.profile(&collection)?;
                crate::engine::index_integration::index_geohash(
                    GeohashRow {
                        collection: &collection,
                        row_id: &row_id,
                        schema: &schema,
                        profile: profile.as_ref(),
                        values: &values,
                    },
                    &fts_state.manager,
                    &crs,
                    text,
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
            let schema = self
                .strict
                .schema(collection)
                .ok_or_else(|| NodeDbError::collection_not_found(collection))?;
            let engine = &self.query_engine;
            let locks =
                StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Rows).await?;
            let mut source = PreparedStrictUnit::begin(
                Arc::clone(&self.strict),
                guard.ordinal_admission(),
                collection,
            )?;

            // Read existing tuple.
            let old_key = source.key_from_value(pk)?;
            let existing = source.read(&old_key).await?.ok_or_else(|| {
                NodeDbError::from(LiteError::UndefinedObject {
                    object: format!("row to patch in strict collection '{collection}'"),
                })
            })?;

            // Re-encode as tuple bytes for the adapter.
            let encoder = nodedb_strict::TupleEncoder::new(&schema);
            let tuple_bytes = encoder
                .encode(&existing)
                .map_err(|e| NodeDbError::from(crate::error::LiteError::from(e)))?;

            // Apply the CRDT patch.
            let patched = crate::engine::strict::crdt_adapter::apply_crdt_set(
                &tuple_bytes,
                &schema,
                field_updates,
            )?;

            // Decode patched tuple back to values.
            let decoder = nodedb_strict::TupleDecoder::new(&schema);
            let new_values = decoder
                .extract_all(&patched)
                .map_err(|e| NodeDbError::from(crate::error::LiteError::from(e)))?;

            // A changed geometry is checked before the batch and indexed once
            // it commits, as a strict insert indexes its own.
            let old_row_id = self.strict.storage_id_for_row(collection, &existing)?;
            let row_id = self.strict.storage_id_for_row(collection, &new_values)?;
            let new_key = source.key_from_row(&new_values)?;
            // A patch that changes the primary key moves the row to its new key.
            if new_key != old_key && source.read(&new_key).await?.is_some() {
                return Err(NodeDbError::from(duplicate_primary_key(collection)));
            }
            let mut spatial = PreparedSpatialMutation::new(
                engine.spatial_handles(),
                next_system_ordinal(guard.ordinal_admission()),
            );
            spatial.stage(row_steps(
                RowWrite {
                    collection,
                    columns: &schema.columns,
                    before: Some((old_row_id.as_str(), existing.as_slice())),
                    after: Some((row_id.as_str(), new_values.as_slice())),
                },
                &engine.crs_context(),
            )?)?;
            if new_key == old_key {
                source.put(&new_values, StrictPutMode::Update).await?;
            } else {
                source.delete(&old_key).await?;
                source
                    .put(&new_values, StrictPutMode::Insert { if_absent: false })
                    .await?;
            }
            commit_strict_unit(
                engine,
                guard.permit(),
                collection,
                source,
                locks.with_spatial(spatial),
                StrictVectorWrites::Rows,
            )
            .await?;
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
