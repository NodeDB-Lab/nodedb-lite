// SPDX-License-Identifier: Apache-2.0

//! Local removal of a collection Origin purged.
//!
//! Every engine and overlay Lite keeps for the collection drops its state,
//! and none of it is queued for Origin: Origin already removed the
//! collection. Each step is a no-op on a collection the engine does not
//! hold, so a repeated purge changes nothing.

use nodedb_types::Namespace;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::source_commit::PreparedSourcePublication;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Drop `name`'s strict, columnar (with its timeseries and spatial
    /// profiles), timeseries, key-value, vector, sparse-vector, R-tree, text
    /// and graph state, and its collection metadata, durably and without queueing any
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
        if self.strict.schema(name).is_some() {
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
                        Ok::<_, LiteError>(ops)
                    },
                )
                .await;
            match dropped {
                Ok(()) => publication.publish(),
                Err(error) => return Err(publication.abort(error)),
            }
            drop(lease);
            self.strict.forget_collection(name)?;
            vectors_cleared = true;
        }
        if self.columnar.schema(name)?.is_some() {
            self.columnar.drop_collection(name).await?;
            self.remove_engine_collection_meta(name).await?;
        }
        self.timeseries
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .truncate_collection(name);
        // Called on the R-tree directly: the truncate path stages deletes
        // for Origin, and a purge sends none.
        self.spatial
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .truncate_collection(name);
        if !vectors_cleared {
            crate::query::physical_visitor::clear_collection_indexes(
                self,
                permit.ordinal_admission(),
                name,
            )
            .await?;
        }
        self.sparse_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .drop_collection(name);
        crate::query::kv_ops::indexes::kv_drop_collection(self, name).await?;
        self.csr
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .remove(name);

        self.fts_state
            .persist_collection_tombstone(&*self.storage, name, permit)
            .await?;
        self.fts_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .drop_collection(name)?;

        self.storage
            .batch_write(&[
                WriteOp::Delete {
                    ns: Namespace::Meta,
                    key: format!("collection:{name}").into_bytes(),
                },
                WriteOp::Delete {
                    ns: Namespace::Meta,
                    key: crate::nodedb::collection::identity::declaration_marker_key(name),
                },
            ])
            .await?;
        Ok(())
    }
}
