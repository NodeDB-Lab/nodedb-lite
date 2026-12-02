// SPDX-License-Identifier: Apache-2.0
//! Reserve the growth one source write adds to its live graph, and retain it after commit.
use super::VectorSourceMutation;
use crate::{
    engine::vector::{HnswParams, VectorIndexKey, VectorState},
    error::LiteError,
    nodedb::LockExt,
    storage::engine::StorageEngine,
};
use nodedb_mem::ReservationToken;
use nodedb_vector::hnsw::{Candidate, Node, graph::MAX_LAYER_CAP};

/// Accounted memory of one live graph and its bindings, spans and codec codes.
pub(crate) struct RetainedVectorMemory {
    pub(crate) graph: Option<ReservationToken>,
    pub(crate) metadata: ReservationToken,
}

/// Memory one prepared write holds from preparation until publication.
pub(super) struct PreparedMemory {
    /// Nodes this write adds to the live graph.
    graph: ReservationToken,
    /// Bindings, spans and codec codes this write adds.
    metadata: ReservationToken,
    /// Source images, insert traversal, and codec training, released at publication.
    _scratch: ReservationToken,
    /// Estimated resident bytes of one graph node.
    node_bytes: usize,
}

impl PreparedMemory {
    /// Fold this write's growth into the accounted memory of `key`'s live graph.
    ///
    /// `nodes_before` sizes a graph with no accounted memory yet. A reset graph holds none.
    /// The new totals are charged before the old tokens drop, so the step never fails.
    pub(super) fn retain<S: StorageEngine>(
        self,
        state: &VectorState<S>,
        key: &VectorIndexKey,
        nodes_before: usize,
        reset: bool,
    ) {
        // Measured outside the retained-memory lock, and only for a graph with no
        // accounted memory yet. The source lease serializes writers of one key.
        let unaccounted = !reset && !state.prepared_memory.lock_or_recover().contains_key(key);
        let measured = unaccounted.then(|| measured_metadata(state, key));
        let mut retained = state.prepared_memory.lock_or_recover();
        let previous = retained.remove(key);
        let (graph, metadata) = if reset {
            (0, 0)
        } else {
            let base_graph = previous
                .as_ref()
                .and_then(|memory| memory.graph.as_ref())
                .map_or(nodes_before.saturating_mul(self.node_bytes), |token| {
                    token.size()
                });
            // A graph with no accounted memory yet is measured whole. Its bindings
            // and spans already hold this write's growth.
            let metadata = match (&previous, measured) {
                (Some(memory), _) => memory.metadata.size().saturating_add(self.metadata.size()),
                (None, Some(measured)) => measured,
                (None, None) => self.metadata.size(),
            };
            (base_graph.saturating_add(self.graph.size()), metadata)
        };
        retained.insert(
            key.clone(),
            RetainedVectorMemory {
                graph: Some(state.memory.charge(graph)),
                metadata: state.memory.charge(metadata),
            },
        );
        drop(retained);
        drop(previous);
    }
}

/// Replace the accounted memory of `key` with the measured size of `index` and its metadata.
///
/// A compaction shrinks a graph in place, so its accounted memory shrinks with it.
/// Call it after the bindings and spans of `key` match `index`, with neither of them locked.
pub(crate) fn retain_compacted<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    index: &crate::engine::vector::HnswIndex,
) {
    let graph = node_bytes(index.dim(), index.params())
        .unwrap_or(usize::MAX)
        .saturating_mul(index.len());
    let metadata = measured_metadata(state, key);
    let memory = RetainedVectorMemory {
        graph: Some(state.memory.charge(graph)),
        metadata: state.memory.charge(metadata),
    };
    let previous = state
        .prepared_memory
        .lock_or_recover()
        .insert(key.clone(), memory);
    drop(previous);
}

/// Resident bytes of `key`'s bindings and spans.
fn measured_metadata<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) -> usize {
    let ids = state
        .vector_id_map
        .lock_or_recover()
        .index(key)
        .map_or(0, |ids| ids.memory_usage_bytes());
    let spans = state
        .node_spans
        .lock_or_recover()
        .index(key)
        .map_or(0, |spans| spans.memory_usage_bytes());
    ids.saturating_add(spans)
}

fn exhausted(key: &VectorIndexKey) -> LiteError {
    LiteError::Backpressure {
        detail: format!(
            "vector preparation {key} exceeds addressable memory; reduce the statement or index"
        ),
    }
}

/// Bytes of one visited-set slot: a `u32` key, its control byte, and hash-table slack.
const VISITED_SLOT_BYTES: usize = 16;

/// Resident bytes of one graph node, from its layout in `nodedb_vector`.
///
/// A neighbor list grows to twice its cap before pruning shrinks it.
/// Layer 0 caps at `m0` links. Each upper layer caps at `m` links.
/// One upper layer bounds the expected count, `1 / (m - 1)`, once `m >= 2`.
/// A smaller `m` places nodes up to `MAX_LAYER_CAP` layers high.
/// The node table doubles as it grows, so each node holds two slots.
fn node_bytes(dim: usize, params: &HnswParams) -> Option<usize> {
    let list = |cap: usize| {
        cap.checked_mul(2 * size_of::<u32>())?
            .checked_add(size_of::<Vec<u32>>())
    };
    let upper_layers = if params.m >= 2 { 1 } else { MAX_LAYER_CAP };
    dim.checked_mul(params.dtype.bytes_per_dim())?
        .checked_add(list(params.m0)?)?
        .checked_add(list(params.m)?.checked_mul(upper_layers)?)?
        .checked_add(size_of::<Node>().checked_mul(2)?)
}

/// Bytes one insert's beam search holds in the search arena of a `nodes`-node graph.
///
/// The arena starts at `ef_construction` entries. A search visits at most every node.
/// This estimate caps visits at `ef_construction * m0`, the links one beam expands.
/// Each visit holds an entry in two candidate heaps and one visited-set slot.
fn traversal_bytes(nodes: usize, params: &HnswParams) -> Option<usize> {
    let entries = nodes
        .min(params.ef_construction.checked_mul(params.m0)?)
        .max(params.ef_construction);
    entries.checked_mul(2 * size_of::<Candidate>() + VISITED_SLOT_BYTES)
}

/// Reserve what `mutations` add to the live graph of `key`.
///
/// `nodes` counts the live graph's nodes before the write.
/// `train` reserves codec training, for a write whose sidecar is absent or stale.
pub(super) fn reserve<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    dim: usize,
    params: &HnswParams,
    mutations: &[VectorSourceMutation],
    nodes: usize,
    train: bool,
) -> Result<PreparedMemory, LiteError> {
    let (node, graph, metadata, scratch) = (|| {
        let node = node_bytes(dim, params)?;
        let upserts = mutations
            .iter()
            .filter(|mutation| matches!(mutation, VectorSourceMutation::Upsert { .. }))
            .count();
        let graph = upserts.checked_mul(node)?;
        let traversal = if upserts == 0 {
            0
        } else {
            traversal_bytes(nodes.checked_add(upserts)?, params)?
        };
        let metadata = mutations.iter().try_fold(0usize, |sum, mutation| {
            sum.checked_add(mutation.document_id().len().checked_mul(4)?)?
                .checked_add(160)?
                .checked_add(if train { dim } else { 0 })
        })?;
        let images = mutations.iter().try_fold(0usize, |sum, mutation| {
            sum.checked_add(mutation.document_id().len().checked_mul(16)?)?
                .checked_add(dim.checked_mul(32)?)
        })?;
        // Codec training includes samples, codebooks, and a possible dense rotation.
        let codec = if train {
            dim.checked_mul(dim)?
                .checked_mul(16)?
                .checked_add(dim.checked_mul(8192)?)?
        } else {
            0
        };
        let scratch = images.checked_add(codec)?.checked_add(traversal)?;
        Some((node, graph, metadata, scratch))
    })()
    .ok_or_else(|| exhausted(key))?;
    let reserve = |bytes: usize| {
        state.memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
            detail: format!("vector preparation {key} requires {bytes} bytes: {error}. Increase the vector budget or reduce the statement"),
        })
    };
    Ok(PreparedMemory {
        graph: reserve(graph)?,
        metadata: reserve(metadata)?,
        _scratch: reserve(scratch)?,
        node_bytes: node,
    })
}
