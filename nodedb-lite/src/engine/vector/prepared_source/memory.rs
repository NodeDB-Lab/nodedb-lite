// SPDX-License-Identifier: Apache-2.0
//! Reserve private graph, source images, checkpoints, and codec working memory.
use super::VectorSourceMutation;
use crate::{
    engine::vector::{HnswParams, VectorIndexKey, VectorState},
    error::LiteError,
    nodedb::LockExt,
    storage::engine::StorageEngine,
};
use nodedb_mem::ReservationToken;

pub(crate) struct RetainedVectorMemory {
    pub(crate) graph: Option<ReservationToken>,
    pub(crate) _metadata: ReservationToken,
}
pub(super) struct PreparedMemory {
    pub(super) resident: ReservationToken,
    pub(super) scratch: ReservationToken,
    pub(super) metadata: ReservationToken,
}
impl PreparedMemory {
    pub(super) fn size(&self) -> usize {
        self.resident.size() + self.scratch.size()
    }
    pub(super) fn retain_actual<S: StorageEngine>(
        mut self,
        state: &VectorState<S>,
        key: &VectorIndexKey,
        graph: usize,
        metadata: usize,
    ) -> Result<Self, LiteError> {
        let actual = graph.checked_add(metadata).ok_or_else(|| exhausted(key))?;
        if actual > self.resident.size() {
            return Err(exhausted(key));
        }
        // Release the bound before reserving its smaller measured replacement.
        drop(self.resident);
        self.resident = state.memory.reserve(graph).map_err(|error| LiteError::Backpressure { detail: format!("vector resident {key} requires {graph} bytes: {error}. Increase the vector budget") })?;
        self.metadata = state.memory.reserve(metadata).map_err(|error| LiteError::Backpressure { detail: format!("vector metadata {key} requires {metadata} bytes: {error}. Increase the vector budget") })?;
        Ok(self)
    }
}
fn exhausted(key: &VectorIndexKey) -> LiteError {
    LiteError::Backpressure {
        detail: format!(
            "vector preparation {key} exceeds addressable memory. Reduce the statement or index"
        ),
    }
}

pub(super) fn reserve<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    dim: usize,
    params: &HnswParams,
    mutations: &[VectorSourceMutation],
    quantized: bool,
) -> Result<PreparedMemory, LiteError> {
    let existing = state
        .hnsw_indices
        .lock_or_recover()
        .get(key)
        .map(|index| (index.len(), index.memory_usage_bytes()));
    let ids = state.vector_id_map.lock_or_recover();
    let bound = ids.index(key).map_or(0, |ids| {
        ids.iter()
            .map(|(_, node)| node as usize + 1)
            .max()
            .unwrap_or(0)
    });
    let (spanned, span_bytes) = state
        .node_spans
        .lock_or_recover()
        .index(key)
        .map_or((0, 0), |spans| {
            (spans.node_capacity(), spans.memory_usage_bytes())
        });
    let nodes = existing
        .map_or(bound.max(spanned), |value| value.0)
        .checked_add(mutations.len());
    let (resident, bytes) = (|| {
        let per_node = dim
            .checked_mul(4)?
            .checked_add(params.m.checked_mul(512)?)?
            .checked_add(params.m0.checked_mul(8)?)?
            .checked_add(1024)?;
        let graph = nodes?
            .checked_mul(per_node)?
            .checked_add(existing.map_or(0, |value| value.1))?;
        let images = mutations.iter().try_fold(0usize, |sum, mutation| {
            sum.checked_add(mutation.document_id().len().checked_mul(16)?)?
                .checked_add(dim.checked_mul(32)?)
        })?;
        let metadata = ids
            .index(key)
            .map_or(0, |ids| ids.memory_usage_bytes())
            .checked_add(span_bytes)?
            .checked_mul(8)?;
        // Codec training includes samples, codebooks, and a possible dense rotation.
        let codec = if quantized {
            dim.checked_mul(dim)?
                .checked_mul(16)?
                .checked_add(dim.checked_mul(8192)?)?
        } else {
            0
        };
        let resident = graph
            .checked_mul(2)?
            .checked_add(metadata)?
            .checked_add(codec)?;
        let peak = graph
            .checked_mul(8)?
            .checked_add(images)?
            .checked_add(metadata)?
            .checked_add(codec)?
            .checked_add(65536)?;
        Some((resident, peak))
    })()
    .ok_or_else(|| LiteError::Backpressure {
        detail: format!(
            "vector preparation {key} exceeds addressable memory; reduce the statement or index"
        ),
    })?;
    let reserve = |bytes| {
        state.memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
        detail: format!("vector preparation {key} requires {bytes} bytes: {error}. Increase the vector budget or reduce the statement"),
    })
    };
    let resident = reserve(resident)?;
    let scratch = reserve(bytes - resident.size())?;
    Ok(PreparedMemory {
        resident,
        scratch,
        metadata: reserve(0)?,
    })
}
