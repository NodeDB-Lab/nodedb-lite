//! Batch operations and memory eviction for NodeDbLite.

#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
#[cfg(feature = "graph")]
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
#[cfg(feature = "graph")]
use nodedb_types::id::{EdgeId, NodeId};

#[cfg(all(feature = "vector", feature = "sql"))]
use crate::engine::crdt::CrdtField;
#[cfg(all(feature = "vector", feature = "sql"))]
use crate::engine::crdt::engine::CrdtUnitWrite;
#[cfg(all(feature = "vector", feature = "sql"))]
use crate::engine::vector::resident::check_insert_widths;
#[cfg(all(feature = "vector", feature = "sql"))]
use crate::engine::vector::row::EMBEDDING_DIM_FIELD;

#[cfg(any(feature = "vector", feature = "graph"))]
use super::LockExt;
use super::NodeDbLite;
#[cfg(feature = "graph")]
use super::graph_edges::EdgeInsert;
#[cfg(all(feature = "vector", feature = "sql"))]
use crate::query::vector_source::{VectorChange, VectorSourceCommit};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Batch insert vectors in one durable commit.
    ///
    /// Use this for bulk loading (cold-start hydration, benchmark setup, imports).
    /// Each vector is inserted into HNSW and tracked in the ID map. An id
    /// repeated in the batch, or already indexed, keeps one node: the latest
    /// vector. Each id's embedding dimension merges into its CRDT row, whose
    /// other fields are kept. The rows, the vector source rows and the index
    /// config commit in one storage batch. The batch queues no outbound entry.
    #[cfg(all(feature = "vector", feature = "sql"))]
    pub async fn batch_vector_insert(
        &self,
        collection: &str,
        vectors: &[(&str, &[f32])],
    ) -> NodeDbResult<()> {
        crate::nodedb::collection::check_user_collection(collection)?;
        if vectors.is_empty() {
            return Ok(());
        }
        self.check_pressure(
            &[nodedb_mem::EngineId::Vector, nodedb_mem::EngineId::Crdt],
            "batch vector insert",
        )?;

        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let index_key = VectorIndexKey::new(collection, "");
            // Every vector must fit the collection's index, loaded back if it was
            // evicted, or the batch's first vector when there is none; a refusal
            // writes nothing.
            check_insert_widths(
                &self.vector_state,
                &index_key,
                vectors.iter().map(|(_, e)| e.len()),
            )
            .await?;

            let field_lists = vectors
                .iter()
                .map(|(_, embedding)| {
                    let dim = i64::try_from(embedding.len()).map_err(|_| {
                        NodeDbError::bad_request(format!(
                            "embedding width {} exceeds i64; reduce the vector dimension",
                            embedding.len()
                        ))
                    })?;
                    Ok([(EMBEDDING_DIM_FIELD, loro::LoroValue::I64(dim))])
                })
                .collect::<NodeDbResult<Vec<[CrdtField<'_>; 1]>>>()?;
            // A merge: each vector attaches to its row and keeps its fields.
            let rows: Vec<(&str, CrdtUnitWrite<'_>)> = vectors
                .iter()
                .zip(&field_lists)
                .map(|(&(id, _), fields)| (id, CrdtUnitWrite::SetFields(fields)))
                .collect();
            let mut commit = VectorSourceCommit::begin(
                &self.query_engine,
                guard.permit(),
                collection,
                index_key,
            )
            .await?;
            {
                let mut crdt = self.crdt.lock_or_recover();
                commit
                    .history()
                    .attach(&mut crdt, collection, &rows, true)?;
            }
            let changes = vectors
                .iter()
                .map(|&(id, vector)| VectorChange::Upsert { id, vector })
                .collect();
            commit
                .commit(
                    &self.query_engine,
                    changes,
                    #[cfg(not(target_arch = "wasm32"))]
                    Vec::new(),
                )
                .await?;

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
    /// is valid for all time. Returns each edge's `EdgeId`, in input order.
    #[cfg(feature = "graph")]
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
                edge_id: "",
                properties: properties.clone(),
                valid_from_ms: None,
                valid_until_ms: None,
            })
            .collect();
        #[cfg(feature = "sql")]
        {
            self.insert_edge_unit("batch_graph_insert_edges", collection, &inserts)
                .await
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = inserts;
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Compact all per-collection CSR graph indices (merge buffer into dense arrays).
    #[cfg(feature = "graph")]
    pub fn compact_graph(&self) -> NodeDbResult<()> {
        let memory = self.memory_for(nodedb_mem::EngineId::Graph);
        let mut notes = crate::storage::publish_notes::PublishNotes::new();
        let (compacted, err) = crate::engine::graph::published::with_csr_write(
            &self.csr,
            &self.csr_published,
            &mut notes,
            None,
            |csr_map, deferred| {
                let mut compacted = Vec::with_capacity(csr_map.len());
                for (name, slot) in csr_map.iter_mut() {
                    let (csr, replaced) =
                        match crate::engine::graph::published::cow_csr_mut_replaced(slot, &memory) {
                            Ok(pair) => pair,
                            Err(e) => return (compacted, Some(NodeDbError::from(e))),
                        };
                    if let Some(old) = replaced {
                        deferred.push(old);
                    }
                    if let Err(e) = csr.compact() {
                        return (
                            compacted,
                            Some(NodeDbError::storage(format!(
                                "graph csr compact failed for '{name}': {e}"
                            ))),
                        );
                    }
                    compacted.push(name.clone());
                }
                self.csr_state
                    .lock_or_recover()
                    .record_compacted(csr_map, &compacted);
                (compacted, None)
            },
        );
        notes.handle();
        for name in compacted {
            self.fts_state.commits.snapshots.bump_structural(&name);
        }
        match err {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Evict HNSW collections to reduce memory usage.
    ///
    /// Persists each evicted collection to storage first, then drops
    /// it from memory. Collections are evicted smallest-first.
    #[cfg(feature = "vector")]
    pub async fn evict_collections(&self, max_to_evict: usize) -> NodeDbResult<usize> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self.evict_collections_admitted(max_to_evict).await;
        guard.finish(result)
    }

    #[cfg(feature = "vector")]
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
            // The segment write stages the ledger op that retires the superseded head's segment.
            #[cfg(not(target_arch = "wasm32"))]
            if let (Some(backing_name), Some(segments)) =
                (prepared.backing_name.clone(), segment_store)
            {
                let payload = crate::engine::vector::segment::segment_payload(
                    &*self.storage,
                    &key,
                    std::mem::take(&mut prepared.sources),
                )
                .await?;
                if let Some(op) = crate::engine::vector::segment_retire::write(
                    &*self.storage,
                    segments,
                    &key,
                    &backing_name,
                    payload,
                )
                .await?
                {
                    prepared.ops.push(op);
                }
            }
            let key_ep = self.vector_state.key_epoch(&key);
            let stamp = prepared.stamp.clone();
            self.storage.batch_write(&prepared.ops).await?;
            #[cfg(not(target_arch = "wasm32"))]
            if let Some(segments) = segment_store {
                crate::engine::vector::segment_retire::drain(&*self.storage, segments, &key)
                    .await?;
            }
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
                    .record_flushed_if_epoch(&key, stamp, key_ep);
                if let Some(index) = indices.get(&key) {
                    crate::engine::vector::compact::record_eviction(
                        &self.vector_state,
                        &key,
                        index,
                    );
                }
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

    /// Check memory pressure and evict collections by vector/global level.
    ///
    /// - Emergency (above 95%): evicts 2 collections.
    /// - Critical (85-95%): evicts 1 collection.
    /// - Warning (70-85%) and Normal: evict nothing.
    #[cfg(feature = "vector")]
    pub async fn check_and_evict(&self) -> NodeDbResult<usize> {
        use nodedb_mem::{EngineId, PressureLevel};

        self.update_memory_stats();
        let pressure = self
            .governor
            .engine_pressure(EngineId::Vector)
            .max(self.governor.global_pressure());
        match pressure {
            PressureLevel::Emergency => self.evict_collections(2).await,
            PressureLevel::Critical => self.evict_collections(1).await,
            PressureLevel::Warning | PressureLevel::Normal => Ok(0),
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

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "vector_reopen_tests.rs"]
mod vector_reopen_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "plain_delete_tests.rs"]
mod plain_delete_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "strict_vector_reopen_tests.rs"]
mod strict_vector_reopen_tests;
