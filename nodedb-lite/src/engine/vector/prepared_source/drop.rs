// SPDX-License-Identifier: Apache-2.0
//! Drop every vector index belonging to a collection in one storage batch.

use std::sync::Arc;

use nodedb_types::Namespace;

use super::VectorPreparationLease;
use crate::{
    engine::vector::{VectorIndexKey, VectorState, durable},
    error::LiteError,
    nodedb::LockExt,
    storage::{
        engine::{StorageEngine, WriteOp},
        publish_hook::CommitId,
        publish_notes::PublishNotes,
        source_commit::PreparedSourcePublication,
    },
};

/// Staged drop of every vector index owned by one collection.
pub(crate) struct PreparedVectorDrop<S: StorageEngine> {
    state: Arc<VectorState<S>>,
    keys: Vec<VectorIndexKey>,
    writes: Vec<WriteOp>,
    lease: VectorPreparationLease,
}

/// Publication that removes dropped collection vector indexes after commit.
pub(crate) struct VectorDropPublication<S: StorageEngine> {
    state: Arc<VectorState<S>>,
    keys: Vec<VectorIndexKey>,
}

impl<S: StorageEngine> PreparedVectorDrop<S> {
    /// Stage the removal of every vector index `collection` owns under the
    /// vector preparation lease.
    pub(crate) async fn prepare(
        state: &Arc<VectorState<S>>,
        collection: &str,
    ) -> Result<Self, LiteError> {
        let lease = state.prepare_source_lease().await;
        let keys = collection_keys(state, collection).await?;
        let mut writes = Vec::new();
        for key in &keys {
            writes.extend(durable::delete_collection_ops(&*state.storage, key).await?);
            #[cfg(not(target_arch = "wasm32"))]
            if state.storage.as_vector_segment_ext().is_some() {
                writes.extend(
                    crate::engine::vector::segment_retire::stage_drop(&*state.storage, key).await?,
                );
            }
            for raw in [key.checkpoint_key()?, key.config_key()?, key.sidecar_key()?] {
                writes.push(WriteOp::Delete {
                    ns: Namespace::Vector,
                    key: raw,
                });
            }
        }
        Ok(Self {
            state: Arc::clone(state),
            keys,
            writes,
            lease,
        })
    }

    /// Whether any vector index of the collection was staged for removal.
    pub(crate) fn has_keys(&self) -> bool {
        !self.keys.is_empty()
    }

    /// The batch writes, publication, and lease for a multi-engine commit.
    pub(crate) fn into_parts(
        self,
    ) -> (
        Vec<WriteOp>,
        VectorDropPublication<S>,
        VectorPreparationLease,
    ) {
        (
            self.writes,
            VectorDropPublication {
                state: self.state,
                keys: self.keys,
            },
            self.lease,
        )
    }

    /// Delete retired segment blobs recorded by [`Self::prepare`] after commit.
    pub(crate) async fn drain_dropped(state: &VectorState<S>) -> Result<(), LiteError> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(ext) = state.storage.as_vector_segment_ext() {
            crate::engine::vector::segment_retire::drain_dropped(&*state.storage, ext).await?;
        }
        #[cfg(target_arch = "wasm32")]
        let _ = state;
        Ok(())
    }
}

impl<S: StorageEngine> PreparedSourcePublication for VectorDropPublication<S> {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        for key in &self.keys {
            let (_, replaced_index, replaced_sidecar, replaced_memory) =
                self.state.drop_index_in_memory(key);
            notes.defer_drop((replaced_index, replaced_sidecar, replaced_memory));
        }
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

async fn collection_keys<S: StorageEngine>(
    state: &VectorState<S>,
    collection: &str,
) -> Result<Vec<VectorIndexKey>, LiteError> {
    let owned = |key: &VectorIndexKey| key.collection() == collection;
    let mut keys = Vec::new();
    {
        let indices = state.hnsw_indices.lock_or_recover();
        keys.extend(indices.keys().filter(|k| owned(k)).cloned());
        let evicted = state.evicted.lock_or_recover();
        keys.extend(evicted.iter().filter(|k| owned(k)).cloned());
        let unloadable = state.unloadable.lock_or_recover();
        keys.extend(unloadable.iter().filter(|k| owned(k)).cloned());
    }
    {
        let configs = state.index_configs.lock_or_recover();
        keys.extend(configs.keys().filter(|k| owned(k)).cloned());
        let primary = state.per_index_config.lock_or_recover();
        keys.extend(primary.keys().filter(|k| owned(k)).cloned());
        let revisions = state.graph_revisions.lock_or_recover();
        keys.extend(revisions.keys().filter(|k| owned(k)).cloned());
        let flushed = state.flushed_stamps.lock_or_recover();
        keys.extend(flushed.keys().filter(|k| owned(k)).cloned());
    }
    let durable = durable::list_collections(&*state.storage).await?;
    keys.extend(durable.into_iter().filter(|k| owned(k)));
    keys.sort();
    keys.dedup();
    Ok(keys)
}
