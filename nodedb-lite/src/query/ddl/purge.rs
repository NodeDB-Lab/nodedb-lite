// SPDX-License-Identifier: Apache-2.0

//! Local removal of a collection Origin purged.
//!
//! Every engine and overlay Lite keeps for the collection drops its state
//! in one storage batch, and none of it is queued for Origin: Origin already
//! removed the collection. A refused batch changes nothing. Each part is a
//! no-op on a collection the engine does not hold, so a repeated purge
//! changes nothing.
//!
//! The in-memory state of each engine changes only once the batch commits,
//! at its publication point. The bytes of the columnar segments live outside
//! the batch, so they go once it is durable.

use std::sync::Arc;

use nodedb_types::Namespace;

use crate::engine::document::history::key::coll_prefix;
use crate::engine::document::history::ops::flags;
use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "graph")]
use crate::engine::graph::label_clear::{self, DropCsr};
use crate::engine::sparse_vector::clear::PreparedSparseClear;
#[cfg(feature = "spatial")]
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::strict::forget::ForgetStrictCollection;
use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::PreparedVectorDrop;
use crate::error::LiteError;
use crate::nodedb::KvLocalState;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::prefix_deletes::deletes_under;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::{OwnedPreparedSource, PreparedSourcePublication};

use super::engine_meta::collection_meta_deletes;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Drop `name`'s strict, columnar (with its timeseries and spatial
    /// profiles), metric, key-value, vector, sparse-vector with its source
    /// rows, R-tree, text, document history and graph state with its node
    /// label source rows, and its collection metadata, durably and without
    /// queueing any write for Origin.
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

    /// Purge `name` in one batch under `permit`.
    ///
    /// The locks come in the order each engine's own writes take them: the
    /// KV write-order lock, the columnar catalog and collection leases, the
    /// vector lease, the metric preparation lease, `durable_ddl` for writing,
    /// then the collection's edge gate. With `durable_ddl` held, no strict or
    /// key-value row write and no index DDL runs until the batch publishes.
    /// Every ordinal the purge draws, it draws after the last lock, right
    /// before the batch.
    async fn purge_collection_admitted(
        &self,
        permit: &TextMutationPermit,
        name: &str,
    ) -> Result<(), LiteError> {
        let order =
            crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits).await?;
        #[cfg(feature = "columnar")]
        let columnar = match self.columnar.schema(name)? {
            Some(_) => Some(self.columnar.prepare_drop(name).await?),
            None => None,
        };
        #[cfg(feature = "vector")]
        let vectors = PreparedVectorDrop::prepare(&self.vector_state, name).await?;
        #[cfg(feature = "vector")]
        let has_vector_keys = vectors.has_keys();
        let metric = self.prepare_metric_clear(name).await?;
        let ddl = self.indexes.admit_ddl(&self.fts_state.commits).await?;
        // The edge gate keeps every label write of the collection out until
        // its CSR leaves.
        #[cfg(feature = "graph")]
        let edge_gate = self.edge_write_gates.lock(name).await;

        let (mut writes, strict) = match self.strict.schema(name) {
            Some(_) => (
                self.strict.drop_ops(name).await?,
                Some(ForgetStrictCollection::new(&self.strict, name)),
            ),
            None => (Vec::new(), None),
        };
        #[cfg(feature = "columnar")]
        let (catalog, segments) = match columnar {
            Some(columnar) => {
                writes.extend(columnar.writes);
                (Some(columnar.catalog), Some(columnar.segments))
            }
            None => (None, None),
        };
        #[cfg(not(feature = "columnar"))]
        let catalog: Option<()> = None;
        let metric = match metric {
            Some(mut metric) => {
                writes.extend(metric.source_writes(Arc::clone(&self.governor))?);
                Some(metric)
            }
            None => None,
        };
        let (index_writes, indexes) = self
            .indexes
            .prepare_collection_drop(&*self.storage, &self.fts_state.commits, name, &ddl)
            .await?;
        writes.extend(index_writes);
        writes.extend(crate::query::kv_ops::indexes::kv_row_deletes(&*self.storage, name).await?);
        writes.extend(self.document_history_deletes(name).await?);
        #[cfg(feature = "graph")]
        writes.extend(label_clear::collection_deletes(self.storage.as_ref(), name).await?);
        #[cfg(feature = "fts")]
        let (text_writes, text) = self.fts_state.prepare_collection_drop(name)?;
        #[cfg(feature = "fts")]
        writes.extend(text_writes);
        #[cfg(not(feature = "fts"))]
        let text: Option<()> = None;
        let mut sparse =
            PreparedSparseClear::prepare(&self.sparse_state, self.storage.as_ref(), &[name])
                .await?;
        writes.extend(sparse.take_writes());

        #[cfg(feature = "vector")]
        let (vector_writes, vector_sources, lease) = vectors.into_parts();
        #[cfg(feature = "vector")]
        writes.extend(vector_writes);
        #[cfg(not(feature = "vector"))]
        let vector_sources: Option<()> = None;
        #[cfg(feature = "spatial")]
        let mut spatial = PreparedSpatialMutation::new(
            self.spatial_handles(),
            crate::runtime::next_system_ordinal(permit.ordinal_admission()),
        );
        // A purge queues no spatial delete for Origin.
        #[cfg(feature = "spatial")]
        drop(spatial.drop_collection(self.storage.as_ref(), name).await?);
        #[cfg(feature = "spatial")]
        writes.extend(spatial.take_writes()?);
        #[cfg(not(feature = "spatial"))]
        let spatial: Option<()> = None;
        writes.extend(collection_meta_deletes(name));

        #[cfg(feature = "graph")]
        let csr_drop = DropCsr::new(
            Arc::clone(&self.csr),
            Arc::clone(&self.csr_published),
            Arc::clone(&self.csr_state),
            Arc::clone(&self.fts_state.commits.snapshots),
            name,
        );
        #[cfg(not(feature = "graph"))]
        let csr_drop: Option<()> = None;

        // The catalog change exposes first, then each engine in turn.
        let publication = (
            indexes,
            (
                vector_sources,
                (
                    spatial,
                    (
                        sparse,
                        (
                            (strict, catalog),
                            (
                                (metric, text),
                                (
                                    csr_drop,
                                    (
                                        ForgetKvCollection {
                                            local: Arc::clone(&self.kv_local),
                                            collection: name.to_owned(),
                                        },
                                        crate::storage::snapshot::StructuralEpochBump::new(
                                            &self.fts_state.commits.snapshots,
                                            name,
                                        ),
                                    ),
                                ),
                            ),
                        ),
                    ),
                ),
            ),
        );
        // The locks hold until the batch resolves, and release in reverse
        // order of taking.
        let guards: Vec<Box<dyn Send>> = vec![
            #[cfg(feature = "graph")]
            Box::new(edge_gate),
            Box::new(ddl),
            #[cfg(feature = "vector")]
            Box::new(lease),
            Box::new(order),
        ];
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: Arc::clone(&self.fts_state.commits),
            writes,
            publication,
            queues: Vec::new(),
            guards,
        }
        .execute_admitted(permit)
        .await?;
        #[cfg(feature = "vector")]
        if has_vector_keys {
            PreparedVectorDrop::drain_dropped(&self.vector_state).await?;
        }
        self.remove_schema_version(name);
        self.forget_field_rules(name)?;
        #[cfg(feature = "columnar")]
        match segments {
            Some(segments) => self.columnar.remove_dropped_segments(segments).await,
            None => Ok(()),
        }
        #[cfg(not(feature = "columnar"))]
        {
            Ok(())
        }
    }

    /// The clear of every metric sample of `name`, under the metric
    /// preparation lease. `None` when the metric engine holds no state of
    /// `name`.
    async fn prepare_metric_clear(
        &self,
        name: &str,
    ) -> Result<Option<PreparedTimeseriesMutation>, LiteError> {
        let held = self
            .timeseries
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .holds_collection(name);
        if !held {
            return Ok(None);
        }
        let mut metric = PreparedTimeseriesMutation::prepare(
            Arc::clone(&self.timeseries),
            &self.fts_state.commits,
        )
        .await?;
        metric.candidate.drop_collection(name);
        metric.bump_structural(&self.fts_state.commits.snapshots, name);
        Ok(Some(metric))
    }

    /// The deletes of every document history version of `name`, of every
    /// latest-version pointer, and of its bitemporal flag.
    async fn document_history_deletes(&self, name: &str) -> Result<Vec<WriteOp>, LiteError> {
        let prefix = coll_prefix(name);
        let storage = self.storage.as_ref();
        let mut deletes = deletes_under(storage, Namespace::DocumentHistory, &prefix).await?;
        deletes.extend(deletes_under(storage, Namespace::LatestVersion, &prefix).await?);
        deletes.push(flags::flag_delete(name));
        Ok(deletes)
    }
}

/// Drops the buffered key-value writes and cached values of a purged
/// collection once its batch commits.
///
/// The purge holds the KV write-order lock until the batch resolves, so no
/// buffered write of the collection flushes or lands in between. A refused
/// batch keeps every buffered write.
struct ForgetKvCollection {
    local: Arc<KvLocalState>,
    collection: String,
}

impl PreparedSourcePublication for ForgetKvCollection {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.local.forget_collection(&self.collection);
        PublishNotes::new()
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

#[cfg(test)]
#[path = "purge_tests.rs"]
mod tests;
