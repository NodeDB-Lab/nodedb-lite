// SPDX-License-Identifier: Apache-2.0

//! Remove the soft-deleted nodes of every HNSW index no retained cut reads.
//!
//! [`VectorCompaction::prepare`] takes the vector preparation lease, which
//! every vector source write takes, and holds it until the compaction is
//! persisted. The caller holds the text mutation admission, which writers,
//! flush and eviction take before the lease. Under the resident index lock,
//! each index is compacted in place, and its bindings, spans, codec sidecar,
//! graph generation and accounted memory are renumbered with it.
//!
//! The live graph is derived state, as after any source write. It runs ahead
//! of storage until [`VectorCompaction::persist`] commits its head. A crash
//! before that commit leaves the previous head, which reads the same rows.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::Namespace;

use super::plan;
use crate::engine::vector::checkpoint::PreparedGraphCheckpoint;
use crate::engine::vector::prepared_source::VectorPreparationLease;
use crate::engine::vector::{HnswIndex, VectorIndexKey, VectorState};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::engine::{StorageEngine, WriteOp};

/// One compacted index awaiting persistence.
pub(super) struct CompactedIndex {
    pub key: VectorIndexKey,
    pub prepared: PreparedGraphCheckpoint,
    /// The current sidecar record, or the removal of the record of the previous graph.
    pub sidecar: WriteOp,
    /// The index was not resident before the compaction loaded it.
    pub evict: bool,
}

/// The in-memory compaction of every HNSW index, holding the vector lease until it is persisted.
pub(crate) struct VectorCompaction<S: StorageEngine> {
    pub(super) state: Arc<VectorState<S>>,
    pub(super) _lease: VectorPreparationLease,
    pub(super) jobs: Vec<CompactedIndex>,
    pub(super) removed: usize,
}

impl<S: StorageEngine> VectorCompaction<S> {
    /// Compact every configured index in memory.
    ///
    /// An index stored but not resident is loaded first, and goes back to
    /// storage after its compaction persists. An index the load path marked
    /// unloadable stays as it is. A graph that trails its committed source
    /// stays as it is: its next load rebuilds it from the rows.
    pub(crate) async fn prepare(state: &Arc<VectorState<S>>) -> Result<Self, LiteError> {
        let lease = state.prepare_source_lease().await;
        let mut keys: Vec<_> = state
            .index_configs
            .lock_or_recover()
            .keys()
            .cloned()
            .collect();
        keys.sort();
        #[cfg(not(target_arch = "wasm32"))]
        let segmented = state.storage.as_vector_segment_ext().is_some();
        #[cfg(target_arch = "wasm32")]
        let segmented = false;
        let mut jobs = Vec::new();
        let mut removed = 0;
        for key in keys {
            if state.unloadable.lock_or_recover().contains(&key) {
                continue;
            }
            let resident = state.hnsw_indices.lock_or_recover().contains_key(&key);
            if !resident && !cold_removable(state, &key) {
                continue;
            }
            crate::engine::vector::durable::check_source_authority(state, &key).await?;
            let mut indices = crate::engine::vector::resident::lock_resident(state, &key).await?;
            match compact_locked(state, &mut indices, &key, segmented)? {
                Some((count, prepared, sidecar)) => {
                    removed += count;
                    jobs.push(CompactedIndex {
                        key,
                        prepared,
                        sidecar,
                        evict: !resident,
                    });
                }
                None if !resident => evict(state, &mut indices, &key),
                None => {}
            }
        }
        Ok(Self {
            state: Arc::clone(state),
            _lease: lease,
            jobs,
            removed,
        })
    }

    /// Whether no index lost a node, so nothing awaits persistence.
    pub(crate) fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    /// Soft-deleted nodes removed across every index.
    pub(crate) fn removed(&self) -> usize {
        self.removed
    }
}

/// Whether some graph may hold a soft-deleted node, so a compaction has work.
///
/// It reads memory only and takes no admission. A resident graph counts when
/// it holds a tombstone. A cold graph counts when eviction recorded one.
pub(crate) fn has_tombstones<S: StorageEngine>(state: &VectorState<S>) -> bool {
    let indices = state.hnsw_indices.lock_or_recover();
    if indices.values().any(|index| index.tombstone_count() > 0) {
        return true;
    }
    state
        .cold_tombstones
        .lock_or_recover()
        .iter()
        .any(|(key, nodes)| !indices.contains_key(key) && !nodes.is_empty())
}

/// Record the soft-deleted nodes of `index` as eviction drops it from memory.
///
/// Call it with the resident index map locked.
pub(crate) fn record_eviction<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    index: &HnswIndex,
) {
    state
        .cold_tombstones
        .lock_or_recover()
        .insert(key.clone(), plan::deleted_nodes(index));
}

/// Whether the cold graph of `key` holds a node a compaction removes, from
/// the tombstones its eviction recorded and the resident bindings and spans.
fn cold_removable<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) -> bool {
    let Some(deleted) = state.cold_tombstones.lock_or_recover().get(key).cloned() else {
        return false;
    };
    let ids = state.vector_id_map.lock_or_recover();
    let spans = state.node_spans.lock_or_recover();
    plan::any_removable(&deleted, ids.index(key), spans.index(key))
}

/// Compact `key`'s resident graph and renumber what its node ids key.
///
/// Returns the removed node count, the checkpoint of the compacted graph and
/// its sidecar op. Returns `None` when the graph keeps every node.
fn compact_locked<S: StorageEngine>(
    state: &VectorState<S>,
    indices: &mut HashMap<VectorIndexKey, HnswIndex>,
    key: &VectorIndexKey,
    segmented: bool,
) -> Result<Option<(usize, PreparedGraphCheckpoint, WriteOp)>, LiteError> {
    let Some(index) = indices.get_mut(key) else {
        return Ok(None);
    };
    let Some(config) = state.index_configs.lock_or_recover().get(key).cloned() else {
        return Ok(None);
    };
    let actual = state.graph_revisions.lock_or_recover().get(key).cloned();
    if actual.as_ref() != Some(&config.stamp()) || !config.matches_index(index) {
        return Ok(None);
    }
    let split = {
        let ids = state.vector_id_map.lock_or_recover();
        let spans = state.node_spans.lock_or_recover();
        plan::tombstones(index, key, ids.index(key), spans.index(key))?
    };
    if split.removable == 0 {
        return Ok(None);
    }
    if plan::reads_backing(index) {
        let copy = plan::local_copy(index, key)?;
        *index = copy;
    }
    let (removed, map) = index.compact_with_map_retaining(&split.kept);
    {
        let mut ids = state.vector_id_map.lock_or_recover();
        let remapped = ids
            .index(key)
            .map(|ids| ids.remapped(&map))
            .unwrap_or_default();
        ids.replace_index(key, remapped);
    }
    {
        let mut spans = state.node_spans.lock_or_recover();
        let remapped = spans
            .index(key)
            .map(|spans| spans.remapped(&map))
            .unwrap_or_default();
        spans.replace_index(key, remapped);
    }
    // A new graph generation names the renumbered graph. It drops the sidecar keyed by old ids.
    crate::engine::vector::durable::mark_graph_changed(state, key);
    retrain_sidecar(state, index, key);
    let prepared =
        crate::engine::vector::checkpoint::prepare_checkpoint(state, key, index, segmented)?;
    let sidecar = match crate::engine::vector::sidecar::persist::prepare_current_sidecar_write(
        state,
        key,
        &prepared.stamp,
    )? {
        Some(op) => op,
        None => WriteOp::Delete {
            ns: Namespace::Vector,
            key: key.sidecar_key()?,
        },
    };
    crate::engine::vector::prepared_source::retain_compacted(state, key, index);
    Ok(Some((removed, prepared, sidecar)))
}

/// Train the configured codec sidecar of `key` on its compacted graph.
///
/// A training error leaves no sidecar. Search trains one on demand and reranks in FP32 until then.
fn retrain_sidecar<S: StorageEngine>(
    state: &VectorState<S>,
    index: &HnswIndex,
    key: &VectorIndexKey,
) {
    let codec = state
        .per_index_config
        .lock_or_recover()
        .get(key)
        .and_then(|config| {
            crate::engine::vector::sidecar::install::quant_to_codec_name(config.quantization)
        });
    let Some(codec) = codec else {
        return;
    };
    let bound = state
        .vector_id_map
        .lock_or_recover()
        .index(key)
        .is_some_and(|ids| !ids.is_empty());
    if !bound {
        return;
    }
    match crate::engine::vector::sidecar::build::build_sidecar(index, key, codec, &state.memory) {
        Ok(sidecar) => {
            state
                .codec_sidecars
                .lock_or_recover()
                .insert(key.clone(), sidecar);
            crate::engine::vector::sidecar::mark_sidecar_current(state, key);
        }
        Err(error) => tracing::warn!(
            index_key = %key,
            %error,
            "sidecar training failed after compaction; search trains it on demand"
        ),
    }
}

/// Drop `key`'s graph from memory, as eviction does once its head is stored.
///
/// A key with no resident graph gets no eviction mark: the loader finds nothing to load for it.
pub(super) fn evict<S: StorageEngine>(
    state: &VectorState<S>,
    indices: &mut HashMap<VectorIndexKey, HnswIndex>,
    key: &VectorIndexKey,
) {
    let Some(index) = indices.remove(key) else {
        return;
    };
    record_eviction(state, key, &index);
    state.evicted.lock_or_recover().insert(key.clone());
    if let Some(memory) = state.prepared_memory.lock_or_recover().get_mut(key) {
        memory.graph.take();
    }
}
