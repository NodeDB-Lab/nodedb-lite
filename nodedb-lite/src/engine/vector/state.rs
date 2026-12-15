// SPDX-License-Identifier: Apache-2.0

//! Shared runtime state for HNSW vector search on Lite.
//!
//! Held as `Arc<VectorState<S>>` on both `NodeDbLite<S>` (user-facing
//! entry points) and `LiteQueryEngine<S>` (PhysicalPlan executor) so
//! the visitor pipeline can run vector ops without re-architecting the
//! engine boundary.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, OnceLock};

use nodedb_mem::ScopedMemory;
use nodedb_types::collection_config::VectorPrimaryConfig;
use nodedb_vector::rerank::CodecSidecar;

use crate::engine::strict::StrictEngine;
use crate::engine::vector::HnswIndex;
use crate::engine::vector::id_map::VectorIdMap;
use crate::engine::vector::spans::VectorSpans;
use crate::storage::engine::StorageEngine;

pub struct VectorState<S: StorageEngine> {
    pub(crate) preparation: Arc<tokio::sync::Mutex<()>>,
    pub(crate) prepared_memory: Mutex<
        HashMap<
            crate::engine::vector::VectorIndexKey,
            crate::engine::vector::prepared_source::RetainedVectorMemory,
        >,
    >,
    pub(crate) sidecar_revisions: Mutex<
        HashMap<
            crate::engine::vector::VectorIndexKey,
            crate::engine::vector::checkpoint::GraphStamp,
        >,
    >,
    pub(crate) graph_revisions: Mutex<
        HashMap<
            crate::engine::vector::VectorIndexKey,
            crate::engine::vector::checkpoint::GraphStamp,
        >,
    >,
    pub(crate) flushed_stamps: Mutex<
        HashMap<
            crate::engine::vector::VectorIndexKey,
            crate::engine::vector::checkpoint::GraphStamp,
        >,
    >,
    pub(crate) removed_vectors: Mutex<HashSet<crate::engine::vector::VectorIndexKey>>,
    pub(crate) epochs: Mutex<HashMap<crate::engine::vector::VectorIndexKey, u64>>,
    pub(crate) metadata_dirty: AtomicBool,
    pub(crate) metadata_epoch: AtomicU64,
    pub(crate) index_configs: Mutex<
        HashMap<
            crate::engine::vector::VectorIndexKey,
            crate::engine::vector::durable::StoredVectorConfig,
        >,
    >,
    pub(crate) hnsw_indices: Mutex<HashMap<crate::engine::vector::VectorIndexKey, HnswIndex>>,
    /// Per-index node ↔ document id bindings. Lock order: `hnsw_indices`
    /// first, then this.
    pub(crate) vector_id_map: Mutex<VectorIdMap>,
    /// Per-index system-time spans of the nodes. Lock order: `hnsw_indices`,
    /// then `vector_id_map`, then this.
    pub(crate) node_spans: Mutex<VectorSpans>,
    pub(crate) search_ef: usize,
    pub(crate) storage: Arc<S>,
    /// index_key → trained codec sidecar (populated by S2.a.11).
    pub(crate) codec_sidecars:
        Arc<Mutex<HashMap<crate::engine::vector::VectorIndexKey, CodecSidecar>>>,
    /// Per-(index_key) collection config — populated when a collection is
    /// registered via DDL (C2c will wire that). Lookup is best-effort:
    /// callers that don't find an entry default to F32 storage, matching
    /// the previous behavior.
    pub(crate) per_index_config:
        Arc<Mutex<HashMap<crate::engine::vector::VectorIndexKey, VectorPrimaryConfig>>>,
    /// Index keys whose stored checkpoint exists but cannot be turned into a
    /// usable index — unreadable checkpoint, or a segment that cannot serve the
    /// graph with no durable vectors to rebuild from.
    ///
    /// Without this, `ensure_index_loaded` gives up WITHOUT caching anything, so
    /// every later search on that collection repeats the entire cost — read the
    /// checkpoint, deserialize the full graph, open and validate the segment,
    /// scan the durable rows — and still finds nothing. On a collection with
    /// thousands of nodes that turns one unusable segment into an operation that
    /// pins a core indefinitely while reporting no progress.
    ///
    /// This is a NEGATIVE cache for the load path only. It is not consulted once
    /// the collection is present in `hnsw_indices`, so a later insert, whose
    /// committed source publishes the index, resolves the collection normally
    /// without anything here needing to be cleared.
    pub(crate) unloadable: Mutex<HashSet<crate::engine::vector::VectorIndexKey>>,
    /// Index keys eviction dropped from `hnsw_indices` after writing their
    /// checkpoint. An index absent from memory and named here must be loaded
    /// back before any use: creating an empty one in its place hides every
    /// vector it held. The lazy loader clears the mark once it has loaded
    /// the index or found it unloadable. Lock order: `hnsw_indices` first.
    pub(crate) evicted: Mutex<HashSet<crate::engine::vector::VectorIndexKey>>,
    /// The soft-deleted nodes of each graph eviction dropped from memory.
    ///
    /// Compaction reads it to load a cold graph only when it holds a node to
    /// remove. An entry of a resident graph is stale and goes unread. Lock it
    /// after `hnsw_indices`, and never while holding `vector_id_map` or `node_spans`.
    pub(crate) cold_tombstones:
        Mutex<HashMap<crate::engine::vector::VectorIndexKey, roaring::RoaringBitmap>>,
    /// Memory scope for codec sidecar and rerank allocations owned by this state.
    pub(crate) memory: ScopedMemory,
    /// The strict engine a search at a cut reads strict row bodies from.
    /// Set once, when the query engine is built.
    pub(crate) strict: OnceLock<Arc<StrictEngine<S>>>,
    /// The store's snapshot core, set once when the query engine is built.
    pub(crate) snapshots: OnceLock<Arc<crate::storage::snapshot::SnapshotCore>>,
}

/// Restored state for [`VectorState::from_restored`].
///
/// Grouped into a struct because the constructor otherwise carries five
/// unrelated arguments.
pub struct RestoredVectorState<S: StorageEngine> {
    pub storage: Arc<S>,
    pub search_ef: usize,
    pub indices: HashMap<crate::engine::vector::VectorIndexKey, HnswIndex>,
    pub configs: HashMap<
        crate::engine::vector::VectorIndexKey,
        crate::engine::vector::durable::StoredVectorConfig,
    >,
    pub id_map: VectorIdMap,
    pub spans: VectorSpans,
    pub flushed_stamps: HashMap<
        crate::engine::vector::VectorIndexKey,
        crate::engine::vector::checkpoint::GraphStamp,
    >,
    pub metadata_dirty: bool,
    pub memory: ScopedMemory,
}

impl<S: StorageEngine> VectorState<S> {
    pub fn new(storage: Arc<S>, search_ef: usize, memory: ScopedMemory) -> Self {
        Self {
            preparation: Arc::new(tokio::sync::Mutex::new(())),
            prepared_memory: Mutex::new(HashMap::new()),
            sidecar_revisions: Mutex::new(HashMap::new()),
            graph_revisions: Mutex::new(HashMap::new()),
            flushed_stamps: Mutex::new(HashMap::new()),
            removed_vectors: Mutex::new(HashSet::new()),
            epochs: Mutex::new(HashMap::new()),
            metadata_dirty: AtomicBool::new(false),
            metadata_epoch: AtomicU64::new(0),
            index_configs: Mutex::new(HashMap::new()),
            hnsw_indices: Mutex::new(HashMap::new()),
            vector_id_map: Mutex::new(VectorIdMap::new()),
            node_spans: Mutex::new(VectorSpans::default()),
            search_ef,
            storage,
            codec_sidecars: Arc::new(Mutex::new(HashMap::new())),
            per_index_config: Arc::new(Mutex::new(HashMap::new())),
            unloadable: Mutex::new(HashSet::new()),
            evicted: Mutex::new(HashSet::new()),
            cold_tombstones: Mutex::new(HashMap::new()),
            memory,
            strict: OnceLock::new(),
            snapshots: OnceLock::new(),
        }
    }

    /// Read strict row bodies at a cut from `strict`. A second call keeps
    /// the first engine.
    pub fn set_strict_engine(&self, strict: Arc<StrictEngine<S>>) {
        let _ = self.strict.set(strict);
    }

    /// Attach `snapshots` so vector compactions and index DDL record structural changes.
    pub fn set_snapshots(&self, snapshots: Arc<crate::storage::snapshot::SnapshotCore>) {
        let _ = self.snapshots.set(snapshots);
    }

    pub fn from_restored(restored: RestoredVectorState<S>) -> Self {
        let primary_configs = restored
            .configs
            .iter()
            .filter_map(|(key, config)| {
                config.primary.clone().map(|primary| (key.clone(), primary))
            })
            .collect();
        let graph_revisions = restored
            .indices
            .keys()
            .filter_map(|key| {
                restored
                    .configs
                    .get(key)
                    .map(|config| (key.clone(), config.stamp()))
            })
            .collect();
        Self {
            preparation: Arc::new(tokio::sync::Mutex::new(())),
            prepared_memory: Mutex::new(HashMap::new()),
            sidecar_revisions: Mutex::new(HashMap::new()),
            graph_revisions: Mutex::new(graph_revisions),
            flushed_stamps: Mutex::new(restored.flushed_stamps),
            removed_vectors: Mutex::new(HashSet::new()),
            epochs: Mutex::new(HashMap::new()),
            metadata_dirty: AtomicBool::new(restored.metadata_dirty),
            metadata_epoch: AtomicU64::new(0),
            index_configs: Mutex::new(restored.configs),
            hnsw_indices: Mutex::new(restored.indices),
            vector_id_map: Mutex::new(restored.id_map),
            node_spans: Mutex::new(restored.spans),
            search_ef: restored.search_ef,
            storage: restored.storage,
            codec_sidecars: Arc::new(Mutex::new(HashMap::new())),
            per_index_config: Arc::new(Mutex::new(primary_configs)),
            unloadable: Mutex::new(HashSet::new()),
            evicted: Mutex::new(HashSet::new()),
            cold_tombstones: Mutex::new(HashMap::new()),
            memory: restored.memory,
            strict: OnceLock::new(),
            snapshots: OnceLock::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::engine::{test_governor, test_scoped_memory};
    use crate::storage::pagedb_storage::PagedbStorageMem;

    #[tokio::test]
    async fn per_index_config_starts_empty() {
        let storage = Arc::new(
            PagedbStorageMem::open_in_memory()
                .await
                .expect("in-memory pagedb"),
        );
        let memory = test_scoped_memory(&test_governor(), nodedb_mem::EngineId::Vector);
        let state = VectorState::new(storage, 100, memory);
        let configs = state.per_index_config.lock().expect("lock");
        assert!(
            configs.is_empty(),
            "per_index_config must be empty on construction"
        );
    }
}
