//! Batch operations and memory eviction for NodeDbLite.

use crate::engine::vector::VectorIndexKey;
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::id::{EdgeId, NodeId};

use crate::engine::vector::nodes::{bind_node, encode_sidecar};
use crate::engine::vector::resident::{check_insert_widths, lock_after_source_write};
use crate::engine::vector::row::EMBEDDING_DIM_FIELD;

use super::graph_edges::EdgeInsert;
use super::{LockExt, NodeDbLite};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Batch insert vectors — O(1) CRDT delta export instead of O(N).
    ///
    /// Use this for bulk loading (cold-start hydration, benchmark setup, imports).
    /// Each vector is inserted into HNSW and tracked in the ID map. An id
    /// repeated in the batch, or already indexed, keeps one node: the latest
    /// vector. Each id's embedding dimension merges into its CRDT row, whose
    /// other fields are kept.
    pub async fn batch_vector_insert(
        &self,
        collection: &str,
        vectors: &[(&str, &[f32])],
    ) -> NodeDbResult<()> {
        if vectors.is_empty() {
            return Ok(());
        }

        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            if self.governor.worst_engine_pressure() == nodedb_mem::PressureLevel::Emergency {
                return Err(NodeDbError::storage(
                    crate::error::LiteError::Backpressure {
                        detail:
                            "batch vector insert rejected: memory governor is at Emergency pressure"
                                .into(),
                    },
                ));
            }

            let dim = vectors[0].1.len();
            let index_key = VectorIndexKey::new(collection, "");

            // Every vector must fit the collection's index, loaded back if it was
            // evicted, or the batch's first vector when there is none; a refusal
            // writes nothing.
            check_insert_widths(
                &self.vector_state,
                &index_key,
                vectors.iter().map(|(_, e)| e.len()),
            )
            .await
            .map_err(NodeDbError::from)?;

            // Durable rows first, in ONE batch write. They are the source of truth
            // the in-memory index and the pagedb segment are both derived from: a
            // flush that finds no durable row for a collection writes no segment for
            // it, so skipping this would make a bulk load non-durable.
            {
                let config = crate::engine::vector::durable::config_for_write(
                    &self.vector_state,
                    &index_key,
                    dim,
                )
                .await?;
                let mut ops: Vec<_> = vectors
                    .iter()
                    .filter(|(_, embedding)| !embedding.is_empty())
                    .map(|(id, embedding)| {
                        crate::engine::vector::durable::put_op(&index_key, id, embedding)
                    })
                    .collect::<Result<_, _>>()?;
                if !ops.is_empty() {
                    ops.push(config.put_op(&index_key)?);
                    self.storage
                        .batch_write(&ops)
                        .await
                        .map_err(NodeDbError::storage)?;
                    config.publish(&self.vector_state, &index_key);
                }
            }

            // Each id's final node, for the codec sidecar: a node an id held
            // earlier in the batch is already tombstoned.
            let mut bound: std::collections::HashMap<&str, (u32, &[f32])> =
                std::collections::HashMap::with_capacity(vectors.len());
            {
                // The source write above advanced the config past the resident
                // graph's stamp; `bind_node` marks the graph current again.
                // `check_insert_widths` already loaded and checked the index.
                let mut resident = lock_after_source_write(&self.vector_state, &index_key, dim)
                    .await
                    .map_err(NodeDbError::from)?;
                let index = resident.index();
                for &(id, embedding) in vectors {
                    let node = bind_node(
                        &self.vector_state,
                        index,
                        &index_key,
                        id,
                        embedding.to_vec(),
                    )
                    .map_err(NodeDbError::from)?;
                    bound.insert(id, (node, embedding));
                }
            }
            // Encoded after the index lock is released: installing a sidecar
            // trains on the index.
            for (node, embedding) in bound.into_values() {
                encode_sidecar(&self.vector_state, &index_key, node, embedding)
                    .map_err(|e| NodeDbError::bad_request(e.to_string()))?;
            }

            {
                let mut crdt = self.crdt.lock_or_recover();

                use crate::engine::crdt::{CrdtField, CrdtRowOp, CrdtRowWrite};

                let fields: Vec<Vec<CrdtField<'_>>> = vectors
                    .iter()
                    .map(|&(_, emb)| {
                        vec![(EMBEDDING_DIM_FIELD, loro::LoroValue::I64(emb.len() as i64))]
                    })
                    .collect();

                // A merge: each vector attaches to its row and keeps its fields.
                let ops: Vec<CrdtRowOp<'_>> = vectors
                    .iter()
                    .zip(fields.iter())
                    .map(|(&(id, _), f)| (CrdtRowWrite::SetFields, collection, id, f.as_slice()))
                    .collect();

                crdt.batch_write(&ops).map_err(NodeDbError::from)?;
            }

            self.update_memory_stats();
            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Insert graph edges into `collection` for a bulk load, as one unit:
    /// every edge lands, or none does.
    ///
    /// Takes `graph_insert_edge`'s argument order (`from, to, edge_type,
    /// properties`) and writes through the same unit. A batch of one edge
    /// stores the same `EdgeId` key and fields a single `graph_insert_edge`
    /// call does, so `graph_delete_edge` removes either.
    ///
    /// The per-statement edge cap does not apply to a bulk load. Each edge
    /// takes the write's time as its valid time. Returns each edge's
    /// `EdgeId`, in input order.
    pub async fn batch_graph_insert_edges(
        &self,
        collection: &str,
        edges: &[(NodeId, NodeId, &str, Option<Document>)],
    ) -> NodeDbResult<Vec<EdgeId>> {
        let inserts: Vec<EdgeInsert<'_>> = edges
            .iter()
            .map(|(from, to, label, properties)| EdgeInsert {
                from,
                to,
                label,
                properties: properties.clone(),
                valid_from_ms: None,
                valid_until_ms: None,
            })
            .collect();
        self.insert_edge_unit("batch_graph_insert_edges", collection, &inserts)
            .await
    }

    /// Compact all per-collection CSR graph indices (merge buffer into dense arrays).
    pub fn compact_graph(&self) -> NodeDbResult<()> {
        let mut csr_map = self.csr.lock_or_recover();
        for (name, csr) in csr_map.iter_mut() {
            csr.compact().map_err(|e| {
                NodeDbError::storage(format!("graph csr compact failed for '{name}': {e}"))
            })?;
        }
        Ok(())
    }

    /// Evict HNSW collections to reduce memory usage.
    ///
    /// Persists each evicted collection to storage first, then drops
    /// it from memory. Collections are evicted smallest-first.
    pub async fn evict_collections(&self, max_to_evict: usize) -> NodeDbResult<usize> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self.evict_collections_admitted(max_to_evict).await;
        guard.finish(result)
    }

    async fn evict_collections_admitted(&self, max_to_evict: usize) -> NodeDbResult<usize> {
        let mut evicted = 0;
        let candidates = {
            let indices = self.vector_state.hnsw_indices.lock_or_recover();
            let mut sorted: Vec<_> = indices
                .iter()
                .map(|(key, index)| (key.clone(), index.len()))
                .collect();
            sorted.sort_by_key(|(_, size)| *size);
            sorted
        };
        #[cfg(not(target_arch = "wasm32"))]
        let segment_store = self.storage.as_vector_segment_ext();
        #[cfg(not(target_arch = "wasm32"))]
        let segmented = segment_store.is_some();
        #[cfg(target_arch = "wasm32")]
        let segmented = false;

        for (key, _) in candidates.into_iter().take(max_to_evict) {
            let (prepared, snapshot) = {
                let indices = self.vector_state.hnsw_indices.lock_or_recover();
                let Some(index) = indices.get(&key) else {
                    continue;
                };
                let prepared = crate::engine::vector::checkpoint::prepare_checkpoint(
                    &self.vector_state,
                    &key,
                    index,
                    segmented,
                )?;
                (prepared, (index.len(), index.tombstone_count()))
            };
            #[cfg(not(target_arch = "wasm32"))]
            let mut prepared = prepared;
            #[cfg(not(target_arch = "wasm32"))]
            if let (Some(backing_name), Some(segments)) =
                (prepared.backing_name.as_deref(), segment_store)
                && let Some((dim, vectors, surrogates)) =
                    crate::engine::vector::segment::segment_payload(
                        &*self.storage,
                        &key,
                        std::mem::take(&mut prepared.sources),
                    )
                    .await?
            {
                segments
                    .write_vector_segment(backing_name, dim, &vectors, &surrogates)
                    .await?;
            }
            self.storage.batch_write(&prepared.ops).await?;
            {
                let mut indices = self.vector_state.hnsw_indices.lock_or_recover();
                let unchanged = indices
                    .get(&key)
                    .is_some_and(|index| (index.len(), index.tombstone_count()) == snapshot);
                if !unchanged {
                    return Err(NodeDbError::storage(format!(
                        "vector graph {key} changed during eviction; retry eviction"
                    )));
                }
                prepared.publish(&self.vector_state, &key);
                self.vector_state
                    .evicted
                    .lock_or_recover()
                    .insert(key.clone());
                self.vector_state.unloadable.lock_or_recover().remove(&key);
                indices.remove(&key);
                if let Some(memory) = self
                    .vector_state
                    .prepared_memory
                    .lock_or_recover()
                    .get_mut(&key)
                {
                    memory.graph.take();
                }
            }
            tracing::info!(collection = %key, "HNSW index evicted from memory");
            evicted += 1;
        }
        self.update_memory_stats();
        Ok(evicted)
    }

    /// Check memory pressure and evict collections by the worst engine level.
    ///
    /// - Emergency (above 95%): evicts 2 collections.
    /// - Critical (85-95%): evicts 1 collection.
    /// - Warning (70-85%) and Normal: evict nothing.
    pub async fn check_and_evict(&self) -> NodeDbResult<usize> {
        use nodedb_mem::PressureLevel;

        self.update_memory_stats();
        match self.governor.worst_engine_pressure() {
            PressureLevel::Emergency => self.evict_collections(2).await,
            PressureLevel::Critical => self.evict_collections(1).await,
            PressureLevel::Warning => Ok(0),
            PressureLevel::Normal => Ok(0),
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "vector_checkpoint_storage.rs"]
mod vector_checkpoint_storage;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "vector_checkpoint_tests.rs"]
mod vector_checkpoint_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "vector_truncate_tests.rs"]
mod vector_truncate_tests;
