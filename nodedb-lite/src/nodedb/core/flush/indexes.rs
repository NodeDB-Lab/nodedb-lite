// SPDX-License-Identifier: Apache-2.0

//! Serialize graph and vector index persistence jobs.

use super::super::types::{META_CSR_COLLECTIONS, META_HNSW_COLLECTIONS, VECTOR_SPANS_KEY};
use crate::{
    nodedb::{LockExt, NodeDbLite},
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::{
    Namespace,
    error::{NodeDbError, NodeDbResult},
};

pub(super) struct IndexJobs {
    /// Whether the flush stores any CSR checkpoint. The batch then marks
    /// the stored checkpoints incomplete until they are all written.
    pub csr_present: bool,
    #[cfg(not(target_arch = "wasm32"))]
    pub csr: Vec<(String, Vec<u8>)>,
    pub vectors: Vec<(
        crate::engine::vector::VectorIndexKey,
        crate::engine::vector::checkpoint::PreparedGraphCheckpoint,
    )>,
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

    pub(super) fn stage_indexes(&self, ops: &mut Vec<WriteOp>) -> NodeDbResult<IndexJobs> {
        // ── Persist per-collection CSR indices ──
        // When the pagedb segment extension is available (native PagedbStorage):
        //   - CSR blob → pagedb segment (written after batch_write)
        //   - B+ tree receives only the collection-name index (META_CSR_COLLECTIONS)
        // Otherwise (WASM or non-pagedb native backends):
        //   - CSR blob → B+ tree (Namespace::Graph, CRC32C wrapped)
        #[cfg(not(target_arch = "wasm32"))]
        let graph_seg_ext = self.storage.as_graph_segment_ext();
        #[cfg(not(target_arch = "wasm32"))]
        let csr_segment_data;
        let csr_present;
        {
            let csr_map = self.csr.lock_or_recover();
            // The checkpoints stay untrusted until the flush stores every one
            // of them. With no CSR, an open rebuilds from the edge rows anyway.
            csr_present = !csr_map.is_empty();
            if csr_present {
                ops.push(crate::engine::graph::checkpoint::incomplete_op()?);
            }
            let names: Vec<String> = csr_map.keys().cloned().collect();
            let names_bytes = zerompk::to_msgpack_vec(&names)
                .map_err(|e| NodeDbError::serialization("msgpack", e))?;
            ops.push(WriteOp::Put {
                ns: Namespace::Meta,
                key: META_CSR_COLLECTIONS.to_vec(),
                value: names_bytes,
            });
            // A CSR checkpoint holds no node labels. They commit with the catalog.
            ops.push(crate::engine::graph::node_labels::checkpoint_op(&csr_map)?);

            // Mutated only via the native segment-ext path, compiled out on wasm32.
            #[cfg(not(target_arch = "wasm32"))]
            let mut segment_data: Vec<(String, Vec<u8>)> = Vec::new();
            for (name, index) in csr_map.iter() {
                let checkpoint = index
                    .checkpoint_to_bytes()
                    .map_err(|e| NodeDbError::serialization("csr-checkpoint", e))?;
                #[cfg(not(target_arch = "wasm32"))]
                if graph_seg_ext.is_some() {
                    segment_data.push((name.clone(), checkpoint));
                } else {
                    ops.push(WriteOp::Put {
                        ns: Namespace::Graph,
                        key: format!("csr:{name}").into_bytes(),
                        value: crate::storage::checksum::wrap(&checkpoint),
                    });
                }
                #[cfg(target_arch = "wasm32")]
                ops.push(WriteOp::Put {
                    ns: Namespace::Graph,
                    key: format!("csr:{name}").into_bytes(),
                    value: crate::storage::checksum::wrap(&checkpoint),
                });
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                csr_segment_data = segment_data;
            }
        }

        // Capture graph heads and backing inputs from the same resident snapshot.
        #[cfg(not(target_arch = "wasm32"))]
        let segmented = self.storage.as_vector_segment_ext().is_some();
        #[cfg(target_arch = "wasm32")]
        let segmented = false;
        let mut segment_jobs = Vec::new();
        {
            let indices = self.vector_state.hnsw_indices.lock_or_recover();
            let names: Vec<_> = indices.keys().cloned().collect();
            let names_bytes = zerompk::to_msgpack_vec(&names)
                .map_err(|error| NodeDbError::serialization("vector index catalog", error))?;
            ops.push(WriteOp::Put {
                ns: Namespace::Meta,
                key: META_HNSW_COLLECTIONS.to_vec(),
                value: names_bytes,
            });
            // Durable rows persist on insertion. The derived ID map and spans persist here.
            ops.extend(self.vector_metadata_ops()?);
            {
                let configs = self.vector_state.index_configs.lock_or_recover();
                for (key, config) in configs.iter() {
                    if !indices.contains_key(key) {
                        ops.push(config.put_op(key)?);
                    }
                }
            }
            for (key, index) in indices.iter() {
                let config = self
                    .vector_state
                    .index_configs
                    .lock_or_recover()
                    .get(key)
                    .cloned();
                let actual = self
                    .vector_state
                    .graph_revisions
                    .lock_or_recover()
                    .get(key)
                    .cloned();
                if let Some(config) = &config
                    && actual.as_ref() != Some(&config.stamp())
                {
                    // A failed graph publication cannot bless a stale cache with a newer source revision.
                    ops.push(config.put_op(key)?);
                    continue;
                }
                let prepared = crate::engine::vector::checkpoint::prepare_checkpoint(
                    &self.vector_state,
                    key,
                    index,
                    segmented,
                )?;
                ops.extend(prepared.ops.iter().cloned());
                // Source writes never persist the sidecar. The checkpoint carries it at the graph's stamp.
                if let Some(op) =
                    crate::engine::vector::sidecar::persist::prepare_current_sidecar_write(
                        &self.vector_state,
                        key,
                        &prepared.stamp,
                    )?
                {
                    ops.push(op);
                }
                segment_jobs.push((key.clone(), prepared));
            }
        }

        Ok(IndexJobs {
            csr_present,
            #[cfg(not(target_arch = "wasm32"))]
            csr: csr_segment_data,
            vectors: segment_jobs,
        })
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
