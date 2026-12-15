// SPDX-License-Identifier: Apache-2.0

//! Serialize graph and vector index persistence jobs.

use std::sync::atomic::Ordering;

use super::super::types::{META_HNSW_COLLECTIONS, VECTOR_SPANS_KEY};
use crate::{
    engine::vector::VectorIndexKey,
    engine::vector::checkpoint::PreparedGraphCheckpoint,
    nodedb::{LockExt, NodeDbLite},
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::{
    Namespace,
    error::{NodeDbError, NodeDbResult},
};

pub(super) enum VectorFlushKind {
    Checkpoint {
        prepared: Box<PreparedGraphCheckpoint>,
        sidecar_op: Option<WriteOp>,
    },
    ConfigOnly(WriteOp),
}

pub(super) struct VectorFlushItem {
    pub(super) key: VectorIndexKey,
    pub(super) epoch: u64,
    pub(super) kind: VectorFlushKind,
    pub(super) invalidated: bool,
}

pub(super) struct VectorFlushCapture {
    pub(super) items: Vec<VectorFlushItem>,
    pub(super) removed: Vec<(VectorIndexKey, u64)>,
    pub(super) meta_dirty: bool,
    pub(super) meta_epoch: u64,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// The id-map and span rows of every HNSW index, from their resident state.
    ///
    /// The id map is one MessagePack blob of `(index identity, doc_id, node)`
    /// entries. The spans are one blob of every index's node spans.
    pub(crate) fn vector_metadata_ops(&self) -> NodeDbResult<[WriteOp; 2]> {
        let entries = self
            .vector_state
            .vector_id_map
            .lock_or_recover()
            .to_entries();
        let ids = zerompk::to_msgpack_vec(&entries)
            .map_err(|e| NodeDbError::serialization("vector-id-map", e))?;
        let spans = self.vector_state.node_spans.lock_or_recover().to_entries();
        let spans = zerompk::to_msgpack_vec(&spans)
            .map_err(|error| NodeDbError::serialization("vector node spans", error))?;
        Ok([
            WriteOp::Put {
                ns: Namespace::Vector,
                key: b"hnsw_id_map".to_vec(),
                value: crate::storage::checksum::wrap(&ids),
            },
            WriteOp::Put {
                ns: Namespace::Vector,
                key: VECTOR_SPANS_KEY.to_vec(),
                value: crate::storage::checksum::wrap(&spans),
            },
        ])
    }

    /// Build `META_HNSW_COLLECTIONS`, `hnsw_id_map`, and `VECTOR_SPANS_KEY` write ops.
    pub(super) fn vector_catalog_and_metadata_ops(&self) -> NodeDbResult<Vec<WriteOp>> {
        let names: Vec<_> = self
            .vector_state
            .hnsw_indices
            .lock_or_recover()
            .keys()
            .cloned()
            .collect();
        let names_bytes = zerompk::to_msgpack_vec(&names)
            .map_err(|error| NodeDbError::serialization("vector index catalog", error))?;
        let mut ops = Vec::with_capacity(3);
        ops.push(WriteOp::Put {
            ns: Namespace::Meta,
            key: META_HNSW_COLLECTIONS.to_vec(),
            value: names_bytes,
        });
        ops.extend(self.vector_metadata_ops()?);
        Ok(ops)
    }

    /// Capture only dirty/removed vector indexes in Phase 1 (runs `check_source_authority`
    /// only for dirty keys, skipping clean keys completely).
    pub(super) async fn capture_vector_flush(&self) -> NodeDbResult<Option<VectorFlushCapture>> {
        let dirty_keys = self.vector_state.dirty_keys();
        let removed: Vec<(VectorIndexKey, u64)> = {
            let removed_set = self.vector_state.removed_vectors.lock_or_recover();
            removed_set
                .iter()
                .map(|k| (k.clone(), self.vector_state.key_epoch(k)))
                .collect()
        };
        let meta_dirty = self.vector_state.metadata_dirty.load(Ordering::Acquire);
        let meta_epoch = self.vector_state.metadata_epoch();
        if dirty_keys.is_empty() && removed.is_empty() && !meta_dirty {
            return Ok(None);
        }

        for (key, _) in &dirty_keys {
            crate::engine::vector::durable::check_source_authority(&self.vector_state, key).await?;
        }

        #[cfg(not(target_arch = "wasm32"))]
        let segmented = self.storage.as_vector_segment_ext().is_some();
        #[cfg(target_arch = "wasm32")]
        let segmented = false;

        let mut items = Vec::with_capacity(dirty_keys.len());
        {
            let indices = self.vector_state.hnsw_indices.lock_or_recover();
            for (key, epoch) in dirty_keys {
                let Some(index) = indices.get(&key) else {
                    continue;
                };
                let stale_config_op = {
                    let configs = self.vector_state.index_configs.lock_or_recover();
                    let revisions = self.vector_state.graph_revisions.lock_or_recover();
                    match (configs.get(&key), revisions.get(&key)) {
                        (Some(config), actual) if actual != Some(&config.stamp()) => {
                            Some(config.put_op(&key)?)
                        }
                        _ => None,
                    }
                };
                if let Some(op) = stale_config_op {
                    items.push(VectorFlushItem {
                        key,
                        epoch,
                        kind: VectorFlushKind::ConfigOnly(op),
                        invalidated: false,
                    });
                    continue;
                }
                let prepared = crate::engine::vector::checkpoint::prepare_checkpoint(
                    &self.vector_state,
                    &key,
                    index,
                    segmented,
                )?;
                let sidecar_op =
                    crate::engine::vector::sidecar::persist::prepare_current_sidecar_write(
                        &self.vector_state,
                        &key,
                        &prepared.stamp,
                    )?;
                items.push(VectorFlushItem {
                    key,
                    epoch,
                    kind: VectorFlushKind::Checkpoint {
                        prepared: Box::new(prepared),
                        sidecar_op,
                    },
                    invalidated: false,
                });
            }
        }

        Ok(Some(VectorFlushCapture {
            items,
            removed,
            meta_dirty,
            meta_epoch,
        }))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::engine::vector::VectorIndexKey;
    use crate::{PagedbStorageMem, config::LiteConfig, engine::vector::HnswIndex};
    use nodedb_client::NodeDb;

    #[tokio::test]
    async fn flush_rejects_unreadable_unbound_graph_nodes() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                auto_compact_ms: 0,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        db.vector_insert("vectors", "bound", &[1.0, 2.0], None)
            .await
            .unwrap();
        let key = VectorIndexKey::new("vectors", "");
        {
            let mut indices = db.vector_state.hnsw_indices.lock_or_recover();
            let index = indices.get(&key).unwrap();
            let checkpoint = index.graph_checkpoint_to_bytes().unwrap();
            let restored = HnswIndex::from_checkpoint(&checkpoint).unwrap().unwrap();
            indices.insert(key.clone(), restored);
        }
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .remove_index(&key);
        let error = db.flush().await.unwrap_err();
        assert!(error.to_string().contains("unreadable unbound node"));
    }
}
