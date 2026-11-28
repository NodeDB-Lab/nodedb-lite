// SPDX-License-Identifier: Apache-2.0

//! Local removal of a collection Origin purged.
//!
//! Every engine and overlay Lite keeps for the collection drops its state,
//! and none of it is queued for Origin: Origin already removed the
//! collection. Each step is a no-op on a collection the engine does not
//! hold, so a repeated purge changes nothing.

use std::sync::Arc;

use nodedb_types::Namespace;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::strict::forget::ForgetStrictCollection;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::source_commit::OwnedPreparedSource;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Drop `name`'s strict, columnar (with its timeseries and spatial
    /// profiles), timeseries, key-value, vector, sparse-vector with its
    /// source rows, R-tree, text and graph state with its node label source
    /// rows, and its collection metadata, durably and without queueing any
    /// write for Origin.
    ///
    /// CRDT documents and their pending deltas are not dropped here: the
    /// owning `NodeDbLite` drops them first, with their index entries.
    ///
    /// The purge runs under write admission from its first step.
    pub(crate) async fn purge_collection_local(&self, name: &str) -> Result<(), LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self.purge_collection_admitted(guard.permit(), name).await;
        guard.finish(result)
    }

    async fn purge_collection_admitted(
        &self,
        permit: &TextMutationPermit,
        name: &str,
    ) -> Result<(), LiteError> {
        let mut vectors_cleared = false;
        // The R-tree entries and their source rows clear in the batch that
        // removes the collection's rows, or with its metadata when no engine
        // holds rows. A purge stages no delete for Origin, so the clear has
        // no sync push. The clear draws its ordinal right before the batch
        // that carries it, so no earlier commit publishes that ordinal.
        let mut spatial_staged = false;
        if self.strict.schema(name).is_some() {
            let mut rows_spatial = Some(self.stage_spatial_clear(permit, name).await?);
            spatial_staged = true;
            // The rows and every vector bucket of the collection commit in one batch.
            // The vector lease comes before the index DDL lock, as every vector source takes it.
            let mut vectors = PreparedVectorGroup::begin(&self.vector_state).await;
            crate::query::physical_visitor::stage_collection_clear(
                &mut vectors,
                permit.ordinal_admission(),
                &self.vector_state,
                name,
            )
            .await?;
            let (vector_writes, publication, lease) = vectors.into_parts();
            let spatial_writes = match rows_spatial.as_mut() {
                Some(mutation) => mutation.take_writes()?,
                None => Vec::new(),
            };
            let strict = &self.strict;
            let dropped = self
                .indexes
                .drop_collection_with(
                    &*self.storage,
                    &self.fts_state.commits,
                    name,
                    move || async move {
                        let mut ops = strict.drop_ops(name).await?;
                        ops.extend(vector_writes);
                        ops.extend(spatial_writes);
                        Ok::<_, LiteError>(ops)
                    },
                    (
                        publication,
                        (
                            rows_spatial,
                            ForgetStrictCollection::new(&self.strict, name),
                        ),
                    ),
                    Some(Arc::clone(permit.draws())),
                )
                .await;
            drop(lease);
            dropped?;
            vectors_cleared = true;
        }
        if self.columnar.schema(name)?.is_some() {
            if spatial_staged {
                self.columnar
                    .drop_collection_admitted(name, Some(permit))
                    .await?;
            } else {
                let mut mutation = self.stage_spatial_clear(permit, name).await?;
                spatial_staged = true;
                let writes = mutation.take_writes()?;
                self.columnar
                    .drop_collection_with(name, writes, mutation, Some(permit))
                    .await?;
            }
            self.remove_engine_collection_meta(name).await?;
        }
        self.timeseries
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .truncate_collection(name);
        if !vectors_cleared {
            crate::query::physical_visitor::clear_collection_indexes(self, permit, name).await?;
        }
        crate::query::kv_ops::indexes::kv_drop_collection(self, name).await?;
        // The edge gate keeps every label write of the collection out until
        // its CSR leaves. The node label source rows go in the metadata batch.
        let _edge_gate = self.edge_write_gates.lock(name).await;
        let label_deletes =
            crate::engine::graph::label_clear::collection_deletes(self.storage.as_ref(), name)
                .await?;

        self.fts_state
            .persist_collection_tombstone(&*self.storage, name, permit)
            .await?;
        self.fts_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .drop_collection(name)?;

        let mut metadata = vec![
            WriteOp::Delete {
                ns: Namespace::Meta,
                key: format!("collection:{name}").into_bytes(),
            },
            WriteOp::Delete {
                ns: Namespace::Meta,
                key: crate::nodedb::collection::identity::declaration_marker_key(name),
            },
        ];
        metadata.extend(label_deletes);
        // The sparse entries, their source rows and checkpoint blobs leave
        // in the metadata batch.
        let mut sparse =
            PreparedSparseClear::prepare(&self.sparse_state, self.storage.as_ref(), &[name])
                .await?;
        let spatial = if spatial_staged {
            None
        } else {
            Some(self.stage_spatial_clear(permit, name).await?)
        };
        let spatial = match spatial {
            Some(mut mutation) if !mutation.is_empty() => {
                metadata.extend(mutation.take_writes()?);
                Some(mutation)
            }
            _ => None,
        };
        if spatial.is_none() && sparse.is_empty() {
            self.storage.batch_write(&metadata).await?;
        } else {
            metadata.extend(sparse.take_writes());
            OwnedPreparedSource {
                storage: Arc::clone(&self.storage),
                registry: Arc::clone(&self.fts_state.commits),
                writes: metadata,
                publication: (spatial, sparse),
                #[cfg(not(target_arch = "wasm32"))]
                queues: Vec::new(),
                guards: Vec::new(),
            }
            .execute_admitted(permit)
            .await?;
        }
        // The CSR and its node labels leave once their source rows are gone.
        self.csr
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .remove(name);
        Ok(())
    }

    /// Stage the clear of every R-tree entry `name` holds, at an ordinal drawn under `permit`.
    async fn stage_spatial_clear(
        &self,
        permit: &TextMutationPermit,
        name: &str,
    ) -> Result<PreparedSpatialMutation, LiteError> {
        let mut spatial = PreparedSpatialMutation::new(
            self.spatial_handles(),
            crate::runtime::next_system_ordinal(permit.ordinal_admission()),
        );
        drop(spatial.clear(self.storage.as_ref(), name).await?);
        Ok(spatial)
    }
}
